import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from datetime import datetime

import pytest
import staged_copy
from db import Database
from ingest import (
    build_destination_path,
    destination_file_types_for,
    discover_source_files,
    ingest,
    preview_destination,
)
from PIL import Image


def test_build_destination_path_default_template():
    dt = datetime(2026, 3, 28, 14, 30, 0)
    assert build_destination_path(dt) == "2026/2026-03-28"


def test_build_destination_path_custom_template():
    dt = datetime(2026, 3, 28, 14, 30, 0)
    assert build_destination_path(dt, "%Y/%m") == "2026/03"


def test_build_destination_path_none_returns_unsorted():
    assert build_destination_path(None) == "unsorted"


@pytest.mark.parametrize("filename,folder", [
    ("photo.JPG", "JPEG"), ("photo.jpeg", "JPEG"),
    ("photo.NEF", "RAW"), ("photo.cr3", "RAW"),
    ("photo.png", "PNG"), ("photo.tif", "TIFF"), ("photo.tiff", "TIFF"),
    ("photo.webp", "WEBP"), ("photo.bmp", "BMP"),
])
def test_file_type_folder_templates(filename, folder):
    dt = datetime(2026, 3, 28)
    assert build_destination_path(dt, "{file_type}/%Y/%Y-%m-%d", filename) == f"{folder}/2026/2026-03-28"
    assert build_destination_path(dt, "%Y/{file_type}", filename) == f"2026/{folder}"
    assert build_destination_path(None, "{file_type}", filename) == folder
    assert build_destination_path(None, "{file_type}/%Y", filename) == f"{folder}/unsorted"


@pytest.mark.parametrize("template", ["../{file_type}", "/{file_type}", "C:/{file_type}", "{file_type}/..\\escape"])
def test_file_type_templates_reject_unsafe_paths_even_without_dates(template):
    with pytest.raises(ValueError, match="unsafe folder template"):
        build_destination_path(None, template, "photo.jpg")


def test_file_type_template_requires_source():
    with pytest.raises(ValueError, match="require a source file"):
        build_destination_path(datetime(2026, 3, 28), "{file_type}")


def test_destination_file_types_for_raw_only():
    assert destination_file_types_for("raw") == ("RAW",)


def test_destination_file_types_for_jpeg_covers_all_image_categories():
    # ``jpeg`` accepts every non-RAW image extension, so the guard must
    # cover every category those extensions can produce, not just "JPEG".
    result = set(destination_file_types_for("jpeg"))
    assert "JPEG" in result and "TIFF" in result and "PNG" in result
    assert "RAW" not in result


def test_destination_file_types_for_both_covers_every_category():
    assert set(destination_file_types_for("both")) >= {"RAW", "JPEG", "TIFF"}


def test_destination_file_types_for_extension_list():
    assert destination_file_types_for([".nef", ".jpg"]) == ("JPEG", "RAW")


def test_build_destination_path_rejects_absolute_template():
    import pytest

    dt = datetime(2026, 3, 28, 14, 30, 0)
    with pytest.raises(ValueError, match="unsafe folder template"):
        build_destination_path(dt, "/tmp/%Y")


def test_build_destination_path_rejects_traversal_template():
    import pytest

    dt = datetime(2026, 3, 28, 14, 30, 0)
    with pytest.raises(ValueError, match="unsafe folder template"):
        build_destination_path(dt, "../outside/%Y")


def test_build_destination_path_rejects_backslash_template():
    import pytest

    dt = datetime(2026, 3, 28, 14, 30, 0)
    with pytest.raises(ValueError, match="unsafe folder template"):
        build_destination_path(dt, "..\\outside\\%Y")


def test_build_destination_path_rejects_drive_relative_template():
    import pytest

    dt = datetime(2026, 3, 28, 14, 30, 0)
    with pytest.raises(ValueError, match="unsafe folder template"):
        build_destination_path(dt, "C:%Y")


def _create_test_files(root, filenames):
    """Create test image/raw files in a directory."""
    os.makedirs(root, exist_ok=True)
    for fname in filenames:
        path = os.path.join(root, fname)
        if fname.lower().endswith((".jpg", ".jpeg", ".png")):
            Image.new("RGB", (100, 100), color="green").save(path)
        else:
            # For raw files, just create a dummy file
            with open(path, "wb") as f:
                f.write(b"\x00" * 100)


def test_discover_source_files_both(tmp_path):
    src = str(tmp_path / "sd_card")
    _create_test_files(src, ["IMG_001.jpg", "IMG_001.cr3", "IMG_002.jpg"])
    files = discover_source_files(src, file_types="both")
    names = [f.name for f in files]
    assert "IMG_001.jpg" in names
    assert "IMG_001.cr3" in names
    assert "IMG_002.jpg" in names
    assert len(files) == 3


def test_discover_source_files_jpeg_only(tmp_path):
    src = str(tmp_path / "sd_card")
    _create_test_files(src, ["IMG_001.jpg", "IMG_001.cr3", "IMG_002.jpg"])
    files = discover_source_files(src, file_types="jpeg")
    names = [f.name for f in files]
    assert "IMG_001.jpg" in names
    assert "IMG_002.jpg" in names
    assert "IMG_001.cr3" not in names


def test_discover_source_files_raw_only(tmp_path):
    src = str(tmp_path / "sd_card")
    _create_test_files(src, ["IMG_001.jpg", "IMG_001.cr3"])
    files = discover_source_files(src, file_types="raw")
    names = [f.name for f in files]
    assert "IMG_001.cr3" in names
    assert "IMG_001.jpg" not in names


def test_discover_source_files_skips_hidden(tmp_path):
    src = str(tmp_path / "sd_card")
    _create_test_files(src, [".hidden.jpg", "visible.jpg"])
    files = discover_source_files(src, file_types="both")
    names = [f.name for f in files]
    assert "visible.jpg" in names
    assert ".hidden.jpg" not in names


def test_discover_source_files_recursive(tmp_path):
    src = tmp_path / "sd_card"
    sub = src / "DCIM" / "100CANON"
    _create_test_files(str(sub), ["IMG_001.jpg"])
    files = discover_source_files(str(src), file_types="both")
    assert len(files) == 1
    assert files[0].name == "IMG_001.jpg"


def test_discover_source_files_reports_progress_and_honors_cancel(tmp_path):
    from scanner import ScanCancelled

    src = tmp_path / "sd_card"
    _create_test_files(str(src), ["one.jpg", "two.jpg"])
    progress = []

    files = discover_source_files(
        str(src),
        progress_callback=lambda checked, found: progress.append(
            (checked, found)
        ),
    )
    assert len(files) == 2
    assert progress[-1] == (2, 2)

    with pytest.raises(ScanCancelled):
        discover_source_files(str(src), cancel_check=lambda: True)


def test_discover_source_files_cancels_during_empty_directory_walk(tmp_path):
    """Cancellation must fire during the directory walk itself, not just
    after a candidate file is yielded. A large hierarchy of empty (or
    all-filtered) directories yields no filenames, so a per-candidate
    check alone would leave pause/cancel stuck until the entire walk
    finishes on giant sources like a home directory.
    """
    from scanner import ScanCancelled

    src = tmp_path / "sd_card"
    # Empty directories only — no filenames will be yielded, and no
    # file candidate will ever reach the per-candidate cancel check.
    for i in range(10):
        (src / f"empty_{i}" / "deeper").mkdir(parents=True)

    calls = {"n": 0}

    def cancel_after_first_dir():
        calls["n"] += 1
        return calls["n"] >= 2

    with pytest.raises(ScanCancelled):
        discover_source_files(str(src), cancel_check=cancel_after_first_dir)
    # cancel_check was polled while walking directories even though the
    # tree contained no matching files.
    assert calls["n"] >= 2


def test_discover_source_files_reports_progress_during_empty_directory_walk(
    tmp_path,
):
    """A source dominated by empty (or all-filtered) directories must
    still emit discovery heartbeats while the walk is in progress. The
    outer per-candidate loop only advances when the walker yields a
    filename, so without a heartbeat inside the walk itself the caller
    would see a single completion callback with no way to know the
    traversal is alive during long empty-hierarchy passes.
    """
    src = tmp_path / "sd_card"
    # 200 top-level subdirectories, each with a nested "deeper" child.
    # ``safe_scan_walk`` will visit ~401 directories without yielding a
    # single filename, so the per-candidate loop never advances. The
    # in-generator heartbeat is the only signal the walk is progressing.
    for i in range(200):
        (src / f"empty_{i}" / "deeper").mkdir(parents=True)

    calls = []

    files = discover_source_files(
        str(src),
        progress_callback=lambda checked, found: calls.append(
            (checked, found)
        ),
    )
    assert files == []
    # Every heartbeat during the walk reports (0, 0) — no candidate
    # files have been seen yet. The final completion callback is also
    # (0, 0). We need at least one intermediate heartbeat *before* the
    # completion call so the caller sees the traversal is alive.
    assert len(calls) >= 2, (
        "discover_source_files did not emit any progress heartbeat "
        "while walking an empty-directory hierarchy; the per-candidate "
        "loop never ticks in this shape, so the caller would appear "
        "stalled until completion. calls=" + repr(calls)
    )
    assert all(call == (0, 0) for call in calls), calls


def test_discover_source_files_reports_progress_during_single_large_directory(
    tmp_path, monkeypatch,
):
    """A source dominated by ONE extremely large directory must still emit
    discovery heartbeats while ``safe_scan_walk`` is buffering that
    directory's ``os.scandir`` iterator. ``os.walk``-style semantics
    classify every child into the ``dirs``/``nondirs`` lists before
    yielding the tuple, so the outer per-candidate loop cannot tick until
    the whole enumeration finishes. Without an in-scandir heartbeat the
    Jobs UI would emit one initial phase event and then look stalled for
    the entire directory scan.
    """
    from types import SimpleNamespace

    import image_loader

    root = tmp_path / "sd_card"
    root.mkdir()

    real_scandir = image_loader.os.scandir

    class LongScandir:
        def __init__(self, entries):
            self.entries = entries

        def __iter__(self):
            return iter(self.entries)

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

    # 1024 fake non-image entries — enough to cross several 256-entry
    # in-scandir checkpoints. The safe_scan_walk loop only yields the
    # (dirpath, dirs, nondirs) tuple after enumerating all of them, so a
    # caller-side per-yield heartbeat would fire exactly once.
    fake_entries = [
        SimpleNamespace(
            name=f"blob_{i:04d}.dat",
            path=str(root / f"blob_{i:04d}.dat"),
            is_symlink=lambda: False,
            is_dir=lambda follow_symlinks=True: False,
        )
        for i in range(1024)
    ]

    def fake_scandir(path):
        if path == str(root):
            return LongScandir(fake_entries)
        return real_scandir(path)

    monkeypatch.setattr(image_loader.os, "scandir", fake_scandir)

    calls = []

    files = discover_source_files(
        str(root),
        progress_callback=lambda checked, found: calls.append(
            (checked, found)
        ),
    )
    # None of the fake entries have image suffixes, so the file list stays
    # empty; what matters is the heartbeat cadence during the walk.
    assert files == []
    # A single non-empty directory never triggers the outer empty-directory
    # heartbeat (that guard only fires when the yielded ``filenames`` list
    # is empty), so any (0, 0) call MUST have come from the in-scandir
    # heartbeat riding the 256-entry checkpoint. Without that hook the
    # walker would buffer all 1024 entries into a single yielded tuple and
    # the caller would see nothing until the outer per-candidate loop
    # started incrementing ``checked``.
    zero_progress_calls = [call for call in calls if call == (0, 0)]
    assert zero_progress_calls, (
        "discover_source_files did not emit any (checked=0, found=0) "
        "heartbeat while safe_scan_walk was still buffering a single "
        "large directory; the outer per-candidate loop cannot advance "
        "in this shape, so the caller would appear stalled for the "
        "whole enumeration. calls=" + repr(calls)
    )


def test_discover_source_files_non_recursive(tmp_path):
    src = tmp_path / "sd_card"
    _create_test_files(str(src), ["top.jpg"])
    sub = src / "DCIM"
    _create_test_files(str(sub), ["nested.jpg"])
    files = discover_source_files(str(src), file_types="both", recursive=False)
    assert len(files) == 1
    assert files[0].name == "top.jpg"


def test_discover_source_files_nonexistent_dir():
    files = discover_source_files("/nonexistent/path", file_types="both")
    assert files == []


def test_discover_source_files_skips_excluded_root_itself(tmp_path):
    """Picking a Photos library bundle directly as an import source must
    return no candidates — without a root-level guard, os.walk would still
    open the bundle (prune_scan_dirs only filters children) and trip the
    macOS TCC prompt this guard exists to avoid."""
    src = tmp_path / "Photos Library.photoslibrary"
    _create_test_files(str(src / "originals"), ["managed.jpg"])
    assert discover_source_files(str(src), file_types="both") == []


def test_discover_source_files_skips_source_nested_in_excluded_bundle(tmp_path):
    """Picking a *subfolder* of a Photos library bundle as an import source
    must also return no candidates. A leaf-only check would let
    ``.../Photos Library.photoslibrary/originals`` through (basename
    ``originals`` is unremarkable) and os.walk would open the protected
    bundle subtree and re-trip the macOS TCC prompt this guard exists to
    avoid. The guard must check every ancestor."""
    src = tmp_path / "Photos Library.photoslibrary" / "originals"
    _create_test_files(str(src / "0"), ["managed.jpg"])
    assert discover_source_files(str(src), file_types="both") == []


def test_discover_source_files_non_recursive_skips_bundle_children(tmp_path):
    """``discover_source_files(recursive=False)`` on a normal source
    like ``~/Pictures`` must drop excluded bundle children (direct
    ``Photos Library.photoslibrary`` entries or symlinks pointing at
    one) before the ``is_file()`` filter would stat them. A bare
    ``iterdir() + is_file()`` would follow the symlink to the bundle
    target and re-trip the macOS "access data from other apps" TCC
    prompt this guard exists to avoid.
    """
    import sys
    if sys.platform == "win32":
        pytest.skip("POSIX symlinks required")

    bundle = tmp_path / "Photos Library.photoslibrary"
    _create_test_files(str(bundle / "originals"), ["managed.jpg"])

    src = tmp_path / "sd_card"
    _create_test_files(str(src), ["real.jpg"])
    # Direct bundle child as a sibling.
    _create_test_files(
        str(src / "Photos Library.photoslibrary" / "originals"),
        ["direct_managed.jpg"],
    )
    # Symlinked bundle child.
    os.symlink(str(bundle), str(src / "LibraryAlias"))

    files = discover_source_files(
        str(src), file_types="both", recursive=False
    )
    names = {f.name for f in files}
    assert names == {"real.jpg"}


def test_discover_source_files_non_recursive_does_not_stat_bundle_children(
    tmp_path, monkeypatch
):
    """Belt-and-braces guard for the non-recursive branch. Fails if
    ``Path.is_file`` is ever called on an excluded child — that
    ``is_file`` follows symlinks and would re-trip the macOS TCC
    prompt before the extension filter could reject the entry.
    """
    import sys
    if sys.platform == "win32":
        pytest.skip("POSIX symlinks required")
    from pathlib import Path

    from image_loader import is_excluded_scan_path

    real_is_file = Path.is_file

    def guarded_is_file(self):
        if is_excluded_scan_path(self):
            raise AssertionError(
                f"is_file() called on excluded path before guard: {self}"
            )
        return real_is_file(self)

    monkeypatch.setattr(Path, "is_file", guarded_is_file)

    bundle = tmp_path / "Photos Library.photoslibrary"
    _create_test_files(str(bundle / "originals"), ["managed.jpg"])

    src = tmp_path / "sd_card"
    _create_test_files(str(src), ["real.jpg"])
    _create_test_files(
        str(src / "Photos Library.photoslibrary" / "originals"),
        ["direct_managed.jpg"],
    )
    os.symlink(str(bundle), str(src / "LibraryAlias"))

    files = discover_source_files(
        str(src), file_types="both", recursive=False
    )
    names = {f.name for f in files}
    assert names == {"real.jpg"}


def test_discover_source_files_recursive_streams_candidates(
    tmp_path, monkeypatch
):
    """The recursive walk must stream candidate paths through the
    image-extension/``is_file()`` filter rather than collecting every
    walked filename first. A source like a home directory or external
    disk root can yield millions of non-image filenames; buffering them
    all before the filter would balloon memory proportional to the whole
    tree and stall the preview before any photo is copied. The previous
    ``Path.rglob`` implementation was consumed lazily by ``sorted()`` —
    keep the same streaming behaviour.

    Verified by tracking the interleave of ``safe_scan_walk`` yields
    and ``Path.is_file`` filter calls. If the recursive branch buffers
    every yield first, every ``is_file`` call happens *after* every
    yield; streaming produces interleaved calls.
    """
    from pathlib import Path

    import ingest as ingest_mod

    real_walk = ingest_mod.safe_scan_walk
    real_is_file = Path.is_file

    events = []

    def tracking_walk(top, onerror=None, cancel_check=None, on_scandir_batch=None):
        # Yield one filename per tuple so each name's emission is its own
        # observable event in `events`.
        for dirpath, _dirnames, filenames in real_walk(
            top, onerror=onerror, cancel_check=cancel_check,
            on_scandir_batch=on_scandir_batch,
        ):
            for name in filenames:
                events.append(("yield", name))
                yield dirpath, [], [name]

    def tracking_is_file(self):
        events.append(("is_file", self.name))
        return real_is_file(self)

    monkeypatch.setattr(ingest_mod, "safe_scan_walk", tracking_walk)
    monkeypatch.setattr(Path, "is_file", tracking_is_file)

    src = tmp_path / "src"
    _create_test_files(str(src), ["a.jpg", "b.txt", "c.jpg", "d.txt"])

    files = discover_source_files(str(src), file_types="both")
    assert {f.name for f in files} == {"a.jpg", "c.jpg"}

    yield_indices = [i for i, (kind, _) in enumerate(events) if kind == "yield"]
    is_file_indices = [
        i for i, (kind, _) in enumerate(events) if kind == "is_file"
    ]
    assert yield_indices and is_file_indices
    assert min(is_file_indices) < max(yield_indices), (
        "discover_source_files buffered every walked candidate before "
        "running the image filter — see the streaming requirement in "
        "ingest.discover_source_files. Event order: " + repr(events)
    )


def test_discover_source_files_skips_stat_for_non_matching_extensions(
    tmp_path, monkeypatch
):
    """Non-image entries must be rejected by the extension/hidden-name
    check before ``Path.is_file()`` runs. Sources like a home directory or
    a network mount can contain millions of non-image files; statting each
    one adds a filesystem round-trip per entry and, on remote mounts, can
    turn discovery into a multi-hour operation. The cheap name/suffix
    checks have to filter first.
    """
    from pathlib import Path

    real_is_file = Path.is_file
    is_file_names = []

    def tracking_is_file(self):
        is_file_names.append(self.name)
        return real_is_file(self)

    monkeypatch.setattr(Path, "is_file", tracking_is_file)

    src = tmp_path / "src"
    _create_test_files(
        str(src),
        [
            "keep.jpg",
            "skip.txt",
            "skip.log",
            ".hidden.jpg",
            "another.raw.bak",
        ],
    )

    files = discover_source_files(str(src), file_types="both")
    assert {f.name for f in files} == {"keep.jpg"}

    # Only entries that passed the cheap filters are worth statting.
    assert "skip.txt" not in is_file_names
    assert "skip.log" not in is_file_names
    assert ".hidden.jpg" not in is_file_names
    assert "another.raw.bak" not in is_file_names


def test_discover_source_files_rejects_excluded_source_before_statting(
    tmp_path, monkeypatch
):
    """The bundle guard must run BEFORE ``Path.is_dir`` on the source.

    ``Path.is_dir`` follows symlinks and stat's the target, which alone
    trips the macOS TCC prompt for a directly selected bundle or a
    symlink to one. Fails the test if ``Path.is_dir`` is called on a
    path the exclusion check covers — if the order is wrong, the stat
    sneaks in before the guard returns.
    """
    from pathlib import Path

    from image_loader import is_excluded_scan_path

    real_is_dir = Path.is_dir

    def guarded_is_dir(self):
        if is_excluded_scan_path(self):
            raise AssertionError(
                f"is_dir() called on excluded path before guard: {self}"
            )
        return real_is_dir(self)

    monkeypatch.setattr(Path, "is_dir", guarded_is_dir)

    src = tmp_path / "Photos Library.photoslibrary"
    _create_test_files(str(src / "originals"), ["managed.jpg"])
    assert discover_source_files(str(src), file_types="both") == []


def test_ingest_copies_files_to_date_folders(tmp_path):
    """Files are copied to destination organized by EXIF date (falls back to mtime)."""
    src = tmp_path / "sd_card"
    dst = tmp_path / "nas"
    src.mkdir()
    dst.mkdir()

    # Create a JPEG with known mtime (no EXIF in synthetic images)
    img = Image.new("RGB", (100, 100), color="red")
    img.save(str(src / "photo.jpg"))
    # Set mtime to a known date for predictable fallback
    mtime = datetime(2026, 3, 28, 10, 0, 0).timestamp()
    os.utime(str(src / "photo.jpg"), (mtime, mtime))

    db = Database(str(tmp_path / "test.db"))
    result = ingest(str(src), str(dst), db=db)

    assert result["copied"] == 1
    assert result["total"] == 1
    assert (dst / "2026" / "2026-03-28" / "photo.jpg").exists()


def test_ingest_uses_metadata_dates_when_lightweight_exif_fails(
    tmp_path, monkeypatch
):
    """ExifTool metadata keeps copied files split by capture date."""
    import grouping
    import import_dedup as import_dedup_module
    import metadata as metadata_module

    src = tmp_path / "sd_card"
    dst = tmp_path / "nas"
    src.mkdir()
    dst.mkdir()

    files = ["a.jpg", "b.jpg"]
    for i, name in enumerate(files):
        Image.new("RGB", (100, 100), color=(i * 80, 0, 0)).save(str(src / name))
        mtime = datetime(2026, 3, 30, 12, 0, 0).timestamp()
        os.utime(str(src / name), (mtime, mtime))

    monkeypatch.setattr(
        import_dedup_module, "read_exif_clock", lambda _path: grouping.ExifClock(None, None, None)
    )

    def fake_extract_metadata(paths, restricted_tags=None):
        return {
            str(src / "a.jpg"): {"EXIF": {"DateTimeOriginal": "2026:03:25 10:00:00"}},
            str(src / "b.jpg"): {"EXIF": {"DateTimeOriginal": "2026:03:26 10:00:00"}},
        }

    monkeypatch.setattr(metadata_module, "extract_metadata", fake_extract_metadata)

    db = Database(str(tmp_path / "test.db"))
    result = ingest(str(src), str(dst), db=db)

    assert result["copied"] == 2
    assert (dst / "2026" / "2026-03-25" / "a.jpg").exists()
    assert (dst / "2026" / "2026-03-26" / "b.jpg").exists()
    assert not (dst / "2026" / "2026-03-30" / "a.jpg").exists()


def test_ingest_duplicate_only_reimport_skips_all(tmp_path, monkeypatch):
    """A card whose files all match extra_known_hashes copies nothing.

    The heuristic gate resolves EXIF capture times up front (cheap header
    reads — that's the point of the metadata-first design), but files
    matching known hashes must still be skipped without being copied.
    """
    from scanner import compute_file_hash

    src = tmp_path / "sd_card"
    dst = tmp_path / "nas"
    src.mkdir()
    dst.mkdir()

    files = ["a.jpg", "b.jpg"]
    hashes = set()
    for i, name in enumerate(files):
        Image.new("RGB", (100, 100), color=(i * 80, 0, 0)).save(str(src / name))
        hashes.add(compute_file_hash(str(src / name)))

    db = Database(str(tmp_path / "test.db"))
    result = ingest(
        str(src),
        str(dst),
        db=db,
        skip_duplicates=True,
        extra_known_hashes=hashes,
    )

    assert result["copied"] == 0
    assert result["skipped_duplicate"] == 2


def test_ingest_unsorted_fallback(tmp_path):
    """Files with no EXIF and no readable mtime go to unsorted/."""
    src = tmp_path / "sd_card"
    dst = tmp_path / "nas"
    src.mkdir()
    dst.mkdir()

    # Create a non-image file with a supported extension (will fail EXIF read)
    with open(str(src / "corrupt.jpg"), "wb") as f:
        f.write(b"not a real jpeg")

    db = Database(str(tmp_path / "test.db"))
    result = ingest(str(src), str(dst), db=db)

    assert result["copied"] == 1
    # Falls back to file mtime, so it should end up in a date folder.
    # Only truly unsorted if we can't read mtime either — which doesn't happen on real FS.
    # So we just verify the file was copied somewhere under dst.
    copied_files = list(dst.rglob("corrupt.jpg"))
    assert len(copied_files) == 1


def test_ingest_skip_duplicates(tmp_path):
    """Second ingest of same files detects duplicates via filesystem collision."""
    src = tmp_path / "sd_card"
    dst = tmp_path / "nas"
    src.mkdir()
    dst.mkdir()

    img = Image.new("RGB", (100, 100), color="blue")
    img.save(str(src / "photo.jpg"))

    db = Database(str(tmp_path / "test.db"))

    # First ingest
    result1 = ingest(str(src), str(dst), db=db, skip_duplicates=True)
    assert result1["copied"] == 1

    # Second ingest of same file — should skip
    result2 = ingest(str(src), str(dst), db=db, skip_duplicates=True)
    assert result2["copied"] == 0
    assert result2["skipped_duplicate"] == 1


def test_ingest_skip_duplicates_within_single_batch(tmp_path):
    """Two byte-identical source files (different names) in one import are deduped.

    Regression: the two-pass ingest (hash → partition → copy) must still
    suppress intra-batch duplicates the way the prior single-pass loop
    did, where each copied hash was visible to subsequent iterations.
    """
    import shutil

    src = tmp_path / "sd_card"
    dst = tmp_path / "nas"
    src.mkdir()
    dst.mkdir()

    # Same bytes, two filenames. Different mtimes so a naive
    # "different timestamp → different destination folder" path
    # would copy both — only the hash check catches it.
    Image.new("RGB", (100, 100), color="blue").save(str(src / "IMG_001.jpg"))
    shutil.copyfile(str(src / "IMG_001.jpg"), str(src / "IMG_002.jpg"))
    mtime_a = datetime(2026, 3, 28).timestamp()
    mtime_b = datetime(2026, 4, 15).timestamp()
    os.utime(str(src / "IMG_001.jpg"), (mtime_a, mtime_a))
    os.utime(str(src / "IMG_002.jpg"), (mtime_b, mtime_b))

    db = Database(str(tmp_path / "test.db"))
    result = ingest(str(src), str(dst), db=db, skip_duplicates=True)

    assert result["copied"] == 1
    assert result["skipped_duplicate"] == 1
    # Exactly one file on disk under dst.
    on_disk = [p for p in dst.rglob("*") if p.is_file()]
    assert len(on_disk) == 1


def test_ingest_intra_batch_dup_retries_after_primary_failure(
    tmp_path, monkeypatch
):
    """If the primary copy of a duplicate pair fails in pass 2, a
    byte-identical sibling in the same batch still gets a chance to
    import the bytes.

    Regression: when intra-batch dedup was eagerly marked in pass 1, a
    failed primary copy left every byte-identical sibling permanently
    skipped — no copy ever landed for that content even though the user
    asked for ``skip_duplicates=True`` (which only means "don't import
    bytes I already have", not "give up if the first try fails").
    """
    import shutil


    src = tmp_path / "sd_card"
    dst = tmp_path / "nas"
    src.mkdir()
    dst.mkdir()

    # Two byte-identical files; same mtime so they target the same date folder.
    Image.new("RGB", (100, 100), color="green").save(str(src / "IMG_001.jpg"))
    shutil.copyfile(str(src / "IMG_001.jpg"), str(src / "IMG_002.jpg"))
    mtime = datetime(2026, 3, 28).timestamp()
    os.utime(str(src / "IMG_001.jpg"), (mtime, mtime))
    os.utime(str(src / "IMG_002.jpg"), (mtime, mtime))

    # Fail the primary's copy only; the sibling's copy must proceed.
    real_copy2 = staged_copy.shutil.copy2

    def failing_copy2(src_path, dst_path):
        if str(src_path).endswith("IMG_001.jpg"):
            raise OSError("simulated copy failure")
        return real_copy2(src_path, dst_path)

    monkeypatch.setattr(staged_copy.shutil, "copy2", failing_copy2)

    db = Database(str(tmp_path / "test.db"))
    result = ingest(str(src), str(dst), db=db, skip_duplicates=True)

    assert result["failed"] == 1, result
    assert result["copied"] == 1, result
    assert result["skipped_duplicate"] == 0, result
    # The sibling should have landed under the date folder.
    dest_folder = dst / "2026" / "2026-03-28"
    files_on_disk = sorted(
        p.name for p in dest_folder.iterdir() if p.is_file()
    )
    assert "IMG_002.jpg" in files_on_disk, files_on_disk


def test_ingest_custom_folder_template(tmp_path):
    """Custom folder template is used for organization."""
    src = tmp_path / "sd_card"
    dst = tmp_path / "nas"
    src.mkdir()
    dst.mkdir()

    img = Image.new("RGB", (100, 100), color="green")
    img.save(str(src / "photo.jpg"))
    mtime = datetime(2026, 3, 28, 10, 0, 0).timestamp()
    os.utime(str(src / "photo.jpg"), (mtime, mtime))

    db = Database(str(tmp_path / "test.db"))
    result = ingest(str(src), str(dst), db=db, folder_template="%Y/%m")

    assert result["copied"] == 1
    assert (dst / "2026" / "03" / "photo.jpg").exists()


def test_ingest_skip_duplicates_zero_byte_destination_collision(tmp_path):
    """A zero-byte source that finds a zero-byte file at the exact
    destination path must be treated as a duplicate skip — not as a
    name collision needing ``name_1.ext``.

    Pass 1 deliberately clears ``file_hash`` to ``None`` for zero-byte
    sources so ``EMPTY_FILE_SHA256`` doesn't enter the global
    duplicate-identity index. Pass 2's hash-based exact-match check
    therefore can't recognise the collision; without an explicit
    zero-byte branch a ``skip_duplicates`` retry of an interrupted card
    import would fall through to the numeric-suffix branch and keep
    minting empty placeholders forever.
    """
    src = tmp_path / "card"
    dst = tmp_path / "nas"
    src.mkdir()
    dst.mkdir()

    empty = src / "DSC_0001.NEF"
    empty.write_bytes(b"")
    mtime = datetime(2026, 3, 28).timestamp()
    os.utime(str(empty), (mtime, mtime))

    db = Database(str(tmp_path / "test.db"))
    first = ingest(str(src), str(dst), db=db, skip_duplicates=True)
    assert first["copied"] == 1
    assert first["skipped_duplicate"] == 0

    date_folder = dst / "2026" / "2026-03-28"
    assert sorted(p.name for p in date_folder.iterdir()) == ["DSC_0001.NEF"]

    # Retry the same card: the destination already holds a zero-byte
    # file at the exact path. The retry must skip it, not create
    # ``DSC_0001_1.NEF``.
    second = ingest(str(src), str(dst), db=db, skip_duplicates=True)
    assert second["copied"] == 0, (
        f"retry created an extra placeholder: {second!r}"
    )
    assert second["skipped_duplicate"] == 1
    assert sorted(p.name for p in date_folder.iterdir()) == ["DSC_0001.NEF"], (
        "retry produced a name_1 sibling instead of skipping the existing "
        "zero-byte file"
    )


def test_ingest_filename_collision(tmp_path):
    """Same filename from different source gets a suffix."""
    src1 = tmp_path / "card1"
    src2 = tmp_path / "card2"
    dst = tmp_path / "nas"
    for d in [src1, src2, dst]:
        d.mkdir()

    # Two different images with the same filename
    Image.new("RGB", (100, 100), color="red").save(str(src1 / "IMG_001.jpg"))
    Image.new("RGB", (100, 100), color="blue").save(str(src2 / "IMG_001.jpg"))
    # Give both the same mtime so they end up in the same date folder
    mtime = datetime(2026, 3, 28).timestamp()
    os.utime(str(src1 / "IMG_001.jpg"), (mtime, mtime))
    os.utime(str(src2 / "IMG_001.jpg"), (mtime, mtime))

    db = Database(str(tmp_path / "test.db"))
    ingest(str(src1), str(dst), db=db)
    ingest(str(src2), str(dst), db=db)

    date_folder = dst / "2026" / "2026-03-28"
    files = sorted(f.name for f in date_folder.iterdir())
    assert "IMG_001.jpg" in files
    assert "IMG_001_1.jpg" in files


def test_ingest_progress_callback(tmp_path):
    """Progress callback is called for each file."""
    src = tmp_path / "sd_card"
    dst = tmp_path / "nas"
    src.mkdir()
    dst.mkdir()

    for i in range(3):
        Image.new("RGB", (50, 50)).save(str(src / f"img{i}.jpg"))

    progress_calls = []
    db = Database(str(tmp_path / "test.db"))
    ingest(str(src), str(dst), db=db,
           progress_callback=lambda cur, tot, fname: progress_calls.append((cur, tot, fname)))

    assert len(progress_calls) == 3
    assert progress_calls[-1][0] == 3  # current
    assert progress_calls[-1][1] == 3  # total


@pytest.mark.parametrize("callback_raises", [False, True])
@pytest.mark.parametrize("outcome", [
    "copied", "known_duplicate", "match_failure", "batch_duplicate",
    "empty_collision", "hash_collision", "copy_failure",
])
def test_ingest_progress_once_per_completed_file(
    tmp_path, monkeypatch, caplog, outcome, callback_raises,
):
    import ingest as ingest_module

    src = tmp_path / "card"
    dst = tmp_path / "library"
    src.mkdir()
    dst.mkdir()
    target = src / "target.jpg"
    Image.new("RGB", (50, 50), color="blue").save(target)
    options = {"folder_template": "photos", "verify_by_hash": True}
    expected_calls = [(1, 1, target.name)]
    expected_copied = 0
    expected_skipped = 0
    expected_failed = 0

    if outcome == "known_duplicate":
        options["extra_known_hashes"] = {
            ingest_module.compute_file_hash(str(target)),
        }
        expected_skipped = 1
    elif outcome == "batch_duplicate":
        (src / "first.jpg").write_bytes(target.read_bytes())
        expected_calls = [(1, 2, "first.jpg"), (2, 2, target.name)]
        expected_copied = 1
        expected_skipped = 1
    elif outcome in {"empty_collision", "hash_collision"}:
        if outcome == "empty_collision":
            target.write_bytes(b"")
        (dst / "photos").mkdir()
        (dst / "photos" / target.name).write_bytes(target.read_bytes())
        expected_skipped = 1
    elif outcome == "match_failure":
        def fail_match(self, path):
            raise OSError("simulated match failure")

        monkeypatch.setattr(ingest_module.DuplicateChecker, "match", fail_match)
        expected_failed = 1
    elif outcome == "copy_failure":
        def fail_copy(*args, **kwargs):
            raise OSError("simulated copy failure")

        monkeypatch.setattr(staged_copy.shutil, "copy2", fail_copy)
        expected_failed = 1
    else:
        expected_copied = 1

    calls = []
    callback_error = RuntimeError("progress delivery failed")

    def progress(current, total, filename):
        calls.append((current, total, filename))
        # Raise only on the first target notification: a swallowed exception
        # followed by a retry must not accidentally satisfy pytest.raises.
        if callback_raises and calls == expected_calls:
            raise callback_error

    db = Database(str(tmp_path / "test.db"))
    if callback_raises:
        with pytest.raises(RuntimeError) as raised:
            ingest(str(src), str(dst), db=db, progress_callback=progress, **options)
        assert raised.value is callback_error
        assert "progress delivery failed" not in caplog.text
    else:
        result = ingest(
            str(src), str(dst), db=db, progress_callback=progress, **options,
        )
        assert result["copied"] == expected_copied
        assert result["skipped_duplicate"] == expected_skipped
        assert result["failed"] == expected_failed
        assert result["total"] == len(expected_calls)
    assert calls == expected_calls


def test_ingest_progress_across_both_passes(tmp_path):
    import ingest as ingest_module

    src = tmp_path / "card"
    src.mkdir()
    Image.new("RGB", (50, 50), color="blue").save(src / "copy.jpg")
    Image.new("RGB", (50, 50), color="red").save(src / "duplicate.jpg")
    calls = []
    db = Database(str(tmp_path / "test.db"))
    result = ingest(
        str(src), str(tmp_path / "library"), db=db,
        extra_known_hashes={
            ingest_module.compute_file_hash(str(src / "duplicate.jpg")),
        },
        verify_by_hash=True,
        progress_callback=lambda *event: calls.append(event),
    )

    # The survivor is encountered first, but is only complete in pass 2.
    assert calls == [(1, 2, "duplicate.jpg"), (2, 2, "copy.jpg")]
    assert result["copied"] == 1
    assert result["skipped_duplicate"] == 1
    assert result["failed"] == 0


def test_ingest_cancel_before_next_copy_does_not_report_completion(tmp_path):
    from scanner import ScanCancelled

    src = tmp_path / "card"
    _create_test_files(src, ["first.jpg", "second.jpg"])
    calls = []

    def checkpoint():
        if calls:
            raise ScanCancelled()

    db = Database(str(tmp_path / "test.db"))
    with pytest.raises(ScanCancelled):
        ingest(
            str(src), str(tmp_path / "library"), db=db,
            skip_duplicates=False, pause_callback=checkpoint,
            progress_callback=lambda *event: calls.append(event),
        )

    assert calls == [(1, 2, "first.jpg")]


def test_ingest_skip_duplicates_via_db_hash(tmp_path):
    """Files whose hash is already in the DB (from a prior scan) are skipped."""
    src = tmp_path / "sd_card"
    dst = tmp_path / "nas"
    library = tmp_path / "library"
    for d in [src, dst, library]:
        d.mkdir()

    # Create the same image in both library and source
    img = Image.new("RGB", (100, 100), color="blue")
    img.save(str(library / "existing.jpg"))
    img.save(str(src / "new_copy.jpg"))

    db = Database(str(tmp_path / "test.db"))
    # Scan library to populate file_hash in DB
    from scanner import scan

    scan(str(library), db)

    # Ingest from source -- file hash matches DB, should skip
    result = ingest(str(src), str(dst), db=db, skip_duplicates=True)
    assert result["skipped_duplicate"] == 1
    assert result["copied"] == 0
    # File should NOT exist at destination
    assert not list(dst.rglob("new_copy.jpg"))


def test_ingest_skip_duplicates_false_does_not_skip_db_hash_match(tmp_path):
    """skip_duplicates=False copies even when the source hash already lives in the DB."""
    src = tmp_path / "sd_card"
    dst = tmp_path / "nas"
    library = tmp_path / "library"
    for d in [src, dst, library]:
        d.mkdir()

    img = Image.new("RGB", (100, 100), color="blue")
    img.save(str(library / "existing.jpg"))
    img.save(str(src / "new_copy.jpg"))

    db = Database(str(tmp_path / "test.db"))
    from scanner import scan
    scan(str(library), db)

    # Sanity-check: the DB does know about this hash, so any later
    # silent dedup regression would still trigger here.
    hash_count = db.conn.execute(
        "SELECT COUNT(*) FROM photos WHERE file_hash IS NOT NULL"
    ).fetchone()[0]
    assert hash_count == 1

    result = ingest(str(src), str(dst), db=db, skip_duplicates=False)
    assert result["copied"] == 1
    assert result["skipped_duplicate"] == 0
    assert list(dst.rglob("new_copy.jpg"))


def _fail_copies_named(monkeypatch, *names):
    real_copy2 = staged_copy.shutil.copy2

    def fake_copy2(src_path, dst_path, *args, **kwargs):
        if os.path.basename(str(src_path)) in names:
            raise OSError("simulated copy failure")
        return real_copy2(src_path, dst_path, *args, **kwargs)

    monkeypatch.setattr(staged_copy.shutil, "copy2", fake_copy2)


def test_ingest_result_names_each_file_that_was_not_copied(tmp_path, monkeypatch):
    """A card file that fails to copy is named with its reason, and the
    result's verdict is a failure: a bare count would not tell the user
    which photos are still only on the card."""
    src = tmp_path / "sd_card"
    dst = tmp_path / "nas"
    src.mkdir()
    dst.mkdir()
    Image.new("RGB", (50, 50)).save(str(src / "ok.jpg"))
    Image.new("RGB", (50, 50), color="red").save(str(src / "boom.jpg"))
    _fail_copies_named(monkeypatch, "boom.jpg")

    result = ingest(str(src), str(dst), db=Database(str(tmp_path / "test.db")))

    assert result["copied"] == 1
    assert result["failed"] == 1
    assert result["ok"] is False
    assert result["errors"] == [f"{src / 'boom.jpg'}: simulated copy failure"]
    assert "errors_total" not in result


def test_ingest_result_is_ok_when_every_file_copies(tmp_path):
    src = tmp_path / "sd_card"
    dst = tmp_path / "nas"
    src.mkdir()
    dst.mkdir()
    Image.new("RGB", (50, 50)).save(str(src / "ok.jpg"))

    result = ingest(str(src), str(dst), db=Database(str(tmp_path / "test.db")))

    assert result["ok"] is True
    assert result["errors"] == []


def test_ingest_caps_listed_failures_and_reports_the_full_count(tmp_path, monkeypatch):
    import ingest as ingest_mod

    src = tmp_path / "sd_card"
    dst = tmp_path / "nas"
    src.mkdir()
    dst.mkdir()
    for i, color in enumerate(("red", "green", "blue")):
        Image.new("RGB", (50, 50), color=color).save(str(src / f"boom{i}.jpg"))
    _fail_copies_named(monkeypatch, "boom0.jpg", "boom1.jpg", "boom2.jpg")
    monkeypatch.setattr(ingest_mod, "_MAX_INGEST_ERRORS", 2)

    result = ingest(str(src), str(dst), db=Database(str(tmp_path / "test.db")))

    assert result["failed"] == 3
    assert len(result["errors"]) == 2
    assert result["errors_total"] == 3


def test_ingest_progress_callback_fires_on_failure(tmp_path, monkeypatch):
    """The progress callback fires once per iteration even when copy fails."""
    src = tmp_path / "sd_card"
    dst = tmp_path / "nas"
    src.mkdir()
    dst.mkdir()

    Image.new("RGB", (50, 50)).save(str(src / "ok1.jpg"))
    Image.new("RGB", (50, 50)).save(str(src / "boom.jpg"))
    Image.new("RGB", (50, 50)).save(str(src / "ok2.jpg"))


    real_copy2 = staged_copy.shutil.copy2

    def fake_copy2(src_path, dst_path, *args, **kwargs):
        if os.path.basename(str(src_path)) == "boom.jpg":
            raise OSError("simulated copy failure")
        return real_copy2(src_path, dst_path, *args, **kwargs)

    monkeypatch.setattr(staged_copy.shutil, "copy2", fake_copy2)

    progress_calls = []
    db = Database(str(tmp_path / "test.db"))
    result = ingest(
        str(src), str(dst), db=db,
        progress_callback=lambda cur, tot, fname: progress_calls.append((cur, tot, fname)),
    )

    assert result["failed"] == 1
    assert result["total"] == 3
    assert len(progress_calls) == 3
    boom_calls = [c for c in progress_calls if c[2] == "boom.jpg"]
    assert len(boom_calls) == 1
    assert boom_calls[0][1] == 3  # total carried through


def test_ingest_duplicate_folders_only_under_destination(tmp_path):
    """duplicate_folders must only contain paths under destination_dir.

    Regression test: ingest() globally joins photos+folders to find where
    existing duplicates live. If the match is in a library root other than
    the current destination, returning that out-of-tree path causes the
    pipeline to feed scanner.scan() restrict_dirs that aren't descendants
    of its root, making scanner._ensure_folder() recurse parents all the
    way up to '/' — polluting the active workspace with folders from an
    unrelated library.
    """
    src = tmp_path / "sd_card"
    dst = tmp_path / "new_library"
    old_library = tmp_path / "old_library" / "2023" / "2023-05-10"
    for d in [src, dst, old_library]:
        d.mkdir(parents=True)

    # A photo already lives in an unrelated library root.
    img = Image.new("RGB", (100, 100), color="purple")
    img.save(str(old_library / "old_shot.jpg"))
    # And a byte-identical copy is on the card, about to be ingested into
    # the new library.
    import shutil
    shutil.copy2(str(old_library / "old_shot.jpg"), str(src / "old_shot.jpg"))

    db = Database(str(tmp_path / "test.db"))
    # Scan the old library so its photo ends up in the DB with a file_hash.
    from scanner import scan
    scan(str(old_library.parent.parent), db)

    result = ingest(str(src), str(dst), db=db, skip_duplicates=True)

    # File should still be skipped (cross-library dedup behavior preserved).
    assert result["skipped_duplicate"] == 1
    assert result["copied"] == 0

    # But duplicate_folders must NOT leak the old library's path — it is
    # not a descendant of the destination and must never end up in the
    # pipeline's scan restrict_dirs.
    dup_folders = result.get("duplicate_folders", [])
    assert str(old_library) not in dup_folders, (
        f"duplicate_folders leaked out-of-tree path {str(old_library)!r}; "
        f"got {dup_folders!r}"
    )
    for d in dup_folders:
        assert d.startswith(str(dst)), (
            f"duplicate_folders contains {d!r} which is not under "
            f"destination {str(dst)!r}"
        )


def test_ingest_duplicate_folders_prefers_live_folder_over_stale(tmp_path):
    """When a hash exists in multiple destination subfolders, duplicate_folders
    must not select one whose DB status is not 'ok'.

    Regression: ingest's hash→folder map kept the first row returned by the
    query, which has no ordering or health filter. If a stale/missing folder
    was returned first, restrict_dirs pointed the post-ingest scan at a
    non-existent directory, which the scanner warns on and skips — so the
    live duplicate folder never got linked to the active workspace.
    """
    src = tmp_path / "sd_card"
    dst = tmp_path / "library"
    stale_dir = dst / "2024" / "2024-01-01"
    live_dir = dst / "2024" / "2024-02-02"
    for d in [src, stale_dir, live_dir]:
        d.mkdir(parents=True)

    # Two byte-identical files, one in each destination subfolder.
    img = Image.new("RGB", (100, 100), color="orange")
    img.save(str(stale_dir / "shot.jpg"))
    img.save(str(live_dir / "shot.jpg"))

    db = Database(str(tmp_path / "test.db"))
    from scanner import scan
    scan(str(dst), db)

    # Mark one of the folders as stale at the DB level, as folders.check_health
    # would if the directory had disappeared between scans.
    db.conn.execute(
        "UPDATE folders SET status = 'missing' WHERE path = ?",
        (str(stale_dir),),
    )
    db.conn.commit()

    # Source file with the same hash.
    import shutil
    shutil.copy2(str(live_dir / "shot.jpg"), str(src / "shot.jpg"))

    result = ingest(str(src), str(dst), db=db, skip_duplicates=True)

    assert result["skipped_duplicate"] == 1
    assert result["copied"] == 0

    dup_folders = result.get("duplicate_folders", [])
    assert str(stale_dir) not in dup_folders, (
        f"duplicate_folders picked the stale folder {str(stale_dir)!r}; "
        f"got {dup_folders!r}"
    )
    assert str(live_dir) in dup_folders, (
        f"duplicate_folders should contain the live folder {str(live_dir)!r}; "
        f"got {dup_folders!r}"
    )


def test_ingest_duplicate_folders_rejects_sql_like_wildcard_siblings(tmp_path):
    """duplicate_folders must not leak siblings that only match because of
    SQL LIKE wildcard characters in the destination path.

    Regression: the subtree filter was expressed as ``f.path LIKE ?`` with
    the destination path spliced in directly. SQLite's LIKE treats ``_`` as
    a single-char wildcard, so a destination like ``.../dest_x`` combined
    with the ``.../dest_x/%`` pattern can match ``.../destXx/sub``, leaking
    a sibling subtree into duplicate_folders and reopening the out-of-tree
    scan problem on destinations whose names contain ``_`` or ``%``.
    """
    src = tmp_path / "sd_card"
    dest_under = tmp_path / "dest_x"
    # Sibling matches the SQL LIKE pattern ``dest_x/%`` because ``_`` is a
    # single-char wildcard. A nested subfolder is required because the
    # pattern demands a literal ``/`` after the wildcard-matched char.
    sibling_nested = tmp_path / "destXx" / "photos"
    for d in [src, dest_under, sibling_nested]:
        d.mkdir(parents=True)

    img = Image.new("RGB", (100, 100), color="teal")
    img.save(str(sibling_nested / "shot.jpg"))

    db = Database(str(tmp_path / "test.db"))
    from scanner import scan
    scan(str(tmp_path), db)

    import shutil
    shutil.copy2(str(sibling_nested / "shot.jpg"), str(src / "shot.jpg"))

    result = ingest(str(src), str(dest_under), db=db, skip_duplicates=True)

    assert result["skipped_duplicate"] == 1
    assert result["copied"] == 0
    dup_folders = result.get("duplicate_folders", [])
    assert str(sibling_nested) not in dup_folders, (
        f"duplicate_folders leaked LIKE-wildcard sibling {str(sibling_nested)!r}; "
        f"got {dup_folders!r}"
    )
    # Also verify no path that's not under the destination slipped in.
    for f in dup_folders:
        assert f == str(dest_under) or f.startswith(str(dest_under) + "/"), (
            f"duplicate_folders contains {f!r} which is not under "
            f"destination {str(dest_under)!r}"
        )


@pytest.mark.skipif(
    sys.platform == "win32",
    reason="POSIX-only: ``\\`` is a path separator on Windows, so "
    "``tmp_path / 'photos\\\\archive'`` parses as a child of dest "
    "rather than the literal sibling this test exercises.",
)
def test_ingest_duplicate_folders_rejects_posix_backslash_sibling(tmp_path):
    """duplicate_folders must not leak a literal sibling whose name
    contains ``\\`` on POSIX hosts.

    Regression for the Codex P2 on PR #977 (discussion r3416819572):
    the SQL prefilter previously ran ``REPLACE(f.path, '\\', '/')``
    unconditionally, so a stored row like ``/tmp/photos\\archive``
    (a sibling literally named ``photos\\archive``) compared equal to
    the destination ``/tmp/photos``'s LIKE prefix ``/tmp/photos/%``,
    then passed the ``_path_under_root`` post-filter for the same
    reason, and ended up in duplicate_folders. The pipeline then walked
    that out-of-tree sibling as if it were under the destination.
    """
    src = tmp_path / "sd_card"
    dest = tmp_path / "photos"
    # Literal sibling whose name contains a backslash. On POSIX this is
    # a single folder, NOT a child of "photos".
    sibling = tmp_path / "photos\\archive"
    for d in [src, dest, sibling]:
        d.mkdir(parents=True)

    img = Image.new("RGB", (100, 100), color="magenta")
    img.save(str(sibling / "shot.jpg"))

    db = Database(str(tmp_path / "test.db"))
    from scanner import scan
    scan(str(sibling), db)

    import shutil
    shutil.copy2(str(sibling / "shot.jpg"), str(src / "shot.jpg"))

    result = ingest(str(src), str(dest), db=db, skip_duplicates=True)

    # The byte-identical file in the sibling counts as a known hash, so
    # the ingest still skips it as a duplicate — but the sibling folder
    # must NOT be reported as a destination duplicate_folder.
    assert result["skipped_duplicate"] == 1
    assert result["copied"] == 0
    dup_folders = result.get("duplicate_folders", [])
    assert str(sibling) not in dup_folders, (
        f"duplicate_folders leaked POSIX backslash-named sibling "
        f"{str(sibling)!r}; got {dup_folders!r}"
    )
    # Defense in depth: nothing outside dest slipped through.
    for f in dup_folders:
        assert f == str(dest) or f.startswith(str(dest) + "/"), (
            f"duplicate_folders contains {f!r} which is not under "
            f"destination {str(dest)!r}"
        )


def test_ingest_duplicate_folders_excludes_folder_deleted_from_disk(tmp_path):
    """duplicate_folders must not contain folders that no longer exist on
    disk, even if their DB status is stale ('ok').

    Regression: the pipeline path does not refresh folder health before
    ingest, so a folder deleted since the last scan can still be marked
    ``status='ok'`` in the DB. If such a folder is returned first and
    recorded in duplicate_folders, the post-ingest scan walks a missing
    root and logs a warning without touching anything — the still-existing
    live duplicate folder never gets linked to the active workspace.
    """
    import shutil

    src = tmp_path / "sd_card"
    dst = tmp_path / "library"
    gone_dir = dst / "2024" / "2024-01-01"
    live_dir = dst / "2024" / "2024-02-02"
    for d in [src, gone_dir, live_dir]:
        d.mkdir(parents=True)

    img = Image.new("RGB", (100, 100), color="magenta")
    img.save(str(gone_dir / "shot.jpg"))
    img.save(str(live_dir / "shot.jpg"))

    db = Database(str(tmp_path / "test.db"))
    from scanner import scan
    scan(str(dst), db)

    # Simulate the filesystem disappearing since the last scan, without
    # refreshing DB folder health. gone_dir's row keeps status='ok'.
    shutil.rmtree(str(gone_dir))
    assert not gone_dir.exists()
    row = db.conn.execute(
        "SELECT status FROM folders WHERE path = ?", (str(gone_dir),)
    ).fetchone()
    assert row and row["status"] == "ok", \
        "precondition: DB status must still be stale-ok"

    shutil.copy2(str(live_dir / "shot.jpg"), str(src / "shot.jpg"))
    result = ingest(str(src), str(dst), db=db, skip_duplicates=True)

    assert result["skipped_duplicate"] == 1
    assert result["copied"] == 0
    dup_folders = result.get("duplicate_folders", [])
    assert str(gone_dir) not in dup_folders, (
        f"duplicate_folders contained deleted folder {str(gone_dir)!r}; "
        f"got {dup_folders!r}"
    )
    assert str(live_dir) in dup_folders, (
        f"duplicate_folders should contain the live folder {str(live_dir)!r}; "
        f"got {dup_folders!r}"
    )


def test_ingest_duplicate_folders_tracks_all_destination_matches(tmp_path):
    """When the same hash lives in multiple destination subfolders, every
    one of them must appear in duplicate_folders.

    Regression: the hash→folder map kept only the first row per hash
    (``if fh in known_hash_folder: continue``). In the all-duplicates
    pipeline path, that reduced list was used as restrict_dirs, so the
    other matching folders were never scanned and therefore never linked
    into the active workspace. The user would see one of the duplicate's
    locations but not the others.
    """
    import shutil

    src = tmp_path / "sd_card"
    dst = tmp_path / "library"
    folder_a = dst / "2024" / "2024-03-10"
    folder_b = dst / "2024" / "2024-05-20"
    for d in [src, folder_a, folder_b]:
        d.mkdir(parents=True)

    # Byte-identical file in both destination subfolders — same hash twice.
    img = Image.new("RGB", (100, 100), color="olive")
    img.save(str(folder_a / "shot.jpg"))
    shutil.copy2(str(folder_a / "shot.jpg"), str(folder_b / "shot.jpg"))

    db = Database(str(tmp_path / "test.db"))
    from scanner import scan
    scan(str(dst), db)

    shutil.copy2(str(folder_a / "shot.jpg"), str(src / "shot.jpg"))
    result = ingest(str(src), str(dst), db=db, skip_duplicates=True)

    assert result["skipped_duplicate"] == 1
    assert result["copied"] == 0
    dup_folders = set(result.get("duplicate_folders", []))
    assert str(folder_a) in dup_folders, (
        f"duplicate_folders missing {str(folder_a)!r}; got {dup_folders!r}"
    )
    assert str(folder_b) in dup_folders, (
        f"duplicate_folders missing {str(folder_b)!r}; got {dup_folders!r}"
    )


def test_ingest_duplicate_folders_matches_dest_root_with_trailing_slash(tmp_path):
    """When destination_dir has a trailing slash and the duplicate lives
    directly at the destination root, duplicate_folders must still contain
    that root.

    Regression guard: path normalization between destination_dir (the
    caller's input) and folder paths stored in the DB (which are
    str(Path(...)) without trailing slashes) must agree. If they disagree,
    the ``f.path = ?`` branch of the subtree guard misses duplicates at
    the destination root, duplicate_folders stays empty, and the pipeline
    falls back to a full-tree scan.
    """
    import shutil

    src = tmp_path / "sd_card"
    dst = tmp_path / "library"
    for d in [src, dst]:
        d.mkdir()

    img = Image.new("RGB", (100, 100), color="cyan")
    img.save(str(dst / "root_shot.jpg"))

    db = Database(str(tmp_path / "test.db"))
    from scanner import scan
    scan(str(dst), db)

    shutil.copy2(str(dst / "root_shot.jpg"), str(src / "root_shot.jpg"))

    # Call ingest with a trailing slash on destination_dir.
    result = ingest(str(src), str(dst) + "/", db=db, skip_duplicates=True)

    assert result["skipped_duplicate"] == 1
    assert result["copied"] == 0
    dup_folders = result.get("duplicate_folders", [])
    assert str(dst) in dup_folders, (
        f"duplicate_folders should contain destination root {str(dst)!r} "
        f"even when destination_dir has a trailing slash; got {dup_folders!r}"
    )


def test_ingest_duplicate_folders_flat_import_root_duplicate(tmp_path):
    """Flat imports (folder_template='') put every file directly in the
    destination root. A matching duplicate at the root must show up in
    duplicate_folders so the pipeline scan targets it.
    """
    import shutil

    src = tmp_path / "sd_card"
    dst = tmp_path / "flat_lib"
    for d in [src, dst]:
        d.mkdir()

    img = Image.new("RGB", (100, 100), color="magenta")
    img.save(str(dst / "at_root.jpg"))

    db = Database(str(tmp_path / "test.db"))
    from scanner import scan
    scan(str(dst), db)

    shutil.copy2(str(dst / "at_root.jpg"), str(src / "at_root.jpg"))

    result = ingest(
        str(src), str(dst), db=db,
        skip_duplicates=True, folder_template="",
    )

    assert result["skipped_duplicate"] == 1
    assert result["copied"] == 0
    dup_folders = result.get("duplicate_folders", [])
    assert str(dst) in dup_folders, (
        f"flat-import root duplicate should be tracked; "
        f"got duplicate_folders={dup_folders!r}"
    )


@pytest.mark.skipif(
    sys.platform == "win32",
    reason="POSIX-only: on Windows, destination ``\"/\"`` is drive-relative "
    "(resolves to the current drive root, e.g. ``D:\\``), so a library "
    "scanned on a different drive (e.g. ``C:\\Users\\...\\tmp\\...``) "
    "is correctly NOT under the root destination. The Windows drive-scope "
    "branch is covered by "
    "test_path_under_root_scopes_root_relative_to_current_drive_on_windows.",
)
def test_ingest_duplicate_folders_matches_under_posix_root_destination(tmp_path):
    """When destination_dir is the POSIX filesystem root ("/"), the SQL
    prefilter must still match duplicate folders that live anywhere under
    root.

    Regression: building the LIKE prefix from the fallback ``"/"`` produces
    ``"//%"`` which never matches paths beginning with a single ``"/"``.
    The prefix must instead be derived from the rstrip-ed destination
    (empty string for root → ``"/%"``).
    """
    import shutil

    # tmp_path is itself an absolute POSIX path (e.g. /tmp/pytest-of-.../).
    # It satisfies all four prefilter guards relative to "/": status=ok
    # after scan, the SQL prefix "/%" matches, it is_relative_to("/"), and
    # is_dir() is True.
    src = tmp_path / "sd_card"
    library = tmp_path / "library_under_root"
    for d in [src, library]:
        d.mkdir()

    img = Image.new("RGB", (100, 100), color="yellow")
    img.save(str(library / "shot.jpg"))

    db = Database(str(tmp_path / "test.db"))
    from scanner import scan
    scan(str(library), db)

    shutil.copy2(str(library / "shot.jpg"), str(src / "shot.jpg"))

    # destination_dir="/" — skip_duplicates=True means every source file
    # is a known duplicate, so ingest never attempts to mkdir or copy
    # under "/" on the test host.
    result = ingest(
        str(src), "/", db=db,
        skip_duplicates=True, folder_template="",
    )

    assert result["skipped_duplicate"] == 1
    assert result["copied"] == 0
    dup_folders = result.get("duplicate_folders", [])
    assert str(library) in dup_folders, (
        f"root-destination ingest should surface duplicate folder "
        f"{str(library)!r} under '/'; got duplicate_folders={dup_folders!r}"
    )


def test_ingest_duplicate_folders_matches_unnormalized_stored_path(tmp_path):
    """When the DB holds a folder row whose path contains ``..`` segments
    because a previous scan was run with an unnormalized root, ingesting
    into that same unnormalized destination must still find the row via
    the SQL prefilter.

    Regression: pre-normalizing ``destination_dir`` before building the
    SQL query (with ``os.path.normpath``) turns ``/.../other/../library``
    into ``/.../library`` and queries ``/.../library`` / ``/.../library/%``,
    neither of which matches the raw stored ``/.../other/../library/...``
    string that scanner.scan persists (``Path`` does not collapse ``..``
    segments). ``known_hash_folders`` stays empty and the caller's scan
    then walks the full destination subtree unnecessarily.
    """
    import shutil

    from scanner import scan

    src = tmp_path / "sd_card"
    real_dst = tmp_path / "library"
    sibling = tmp_path / "other"
    for d in [src, real_dst, sibling]:
        d.mkdir()

    # Seed the destination library with a photo and scan it so a folder
    # row exists in the DB.
    Image.new("RGB", (64, 64), color="teal").save(str(real_dst / "keeper.jpg"))
    db = Database(str(tmp_path / "test.db"))
    scan(str(real_dst), db)

    # Rewrite the folder row to an equivalent path that routes through a
    # ``..`` segment. This mimics the state left behind by a prior scan
    # started with an unnormalized root like ``{tmp}/other/../library``.
    unnorm_path = f"{sibling}/../library"
    assert os.path.isdir(unnorm_path)
    db.conn.execute(
        "UPDATE folders SET path = ? WHERE path = ?",
        (unnorm_path, str(real_dst)),
    )
    db.conn.commit()

    # Stage the same file on the "SD card" so it's a byte-for-byte
    # duplicate of the one already in the destination library.
    shutil.copy2(str(real_dst / "keeper.jpg"), str(src / "keeper.jpg"))

    # Ingest into the SAME unnormalized form the DB holds. skip_duplicates
    # should recognise the duplicate AND record the stored folder in
    # duplicate_folders so the post-ingest restrict scan can link it.
    result = ingest(str(src), unnorm_path, db=db, skip_duplicates=True)

    assert result["copied"] == 0
    assert result["skipped_duplicate"] == 1
    dup_folders = result.get("duplicate_folders", [])
    assert unnorm_path in dup_folders, (
        f"expected unnormalized stored path {unnorm_path!r} in "
        f"duplicate_folders; got {dup_folders!r}"
    )


def test_ingest_duplicate_folders_rejects_dot_dot_escape(tmp_path):
    """A DB folder path containing ``..`` segments that lexically starts
    with destination_dir but resolves outside it must not leak into
    duplicate_folders.

    Regression: ``Path.is_relative_to`` is a lexical check on path parts,
    so a stored path like ``/library/../other/photos`` passes
    ``is_relative_to(Path("/library"))`` even though ``os.path.normpath``
    would resolve it to ``/other/photos``. Scanner stores raw strings, so
    a previous scan with an unnormalized root (or any manual DB edit)
    could persist such paths, and without normalization they would end
    up in restrict_dirs and get walked as if under destination.
    """
    import shutil

    src = tmp_path / "sd_card"
    dst = tmp_path / "library"
    escape_target = tmp_path / "other"
    for d in [src, dst, escape_target]:
        d.mkdir()

    img = Image.new("RGB", (100, 100), color="navy")
    img.save(str(escape_target / "shot.jpg"))

    db = Database(str(tmp_path / "test.db"))
    from scanner import scan
    scan(str(escape_target), db)

    # Rewrite the folder row to use a lexical escape that still resolves
    # to the same real directory on disk. The ``..`` leg pretends to be
    # anchored at dst, so is_relative_to(dst) lexically succeeds, but the
    # actual resolution points outside dst.
    escape_path = f"{dst}/../other"
    db.conn.execute(
        "UPDATE folders SET path = ? WHERE path = ?",
        (escape_path, str(escape_target)),
    )
    db.conn.commit()

    shutil.copy2(str(escape_target / "shot.jpg"), str(src / "shot.jpg"))

    result = ingest(str(src), str(dst), db=db, skip_duplicates=True)

    assert result["skipped_duplicate"] == 1
    assert result["copied"] == 0
    dup_folders = result.get("duplicate_folders", [])
    assert escape_path not in dup_folders, (
        f"duplicate_folders accepted lexical .. escape {escape_path!r}; "
        f"got {dup_folders!r}"
    )
    # And make sure nothing outside dst slipped through under a different
    # disguise.
    import os
    for f in dup_folders:
        resolved = os.path.normpath(f)
        assert resolved == str(dst) or resolved.startswith(str(dst) + os.sep), (
            f"duplicate_folders contains {f!r} (normpath={resolved!r}) "
            f"which is not under destination {str(dst)!r}"
        )


def test_path_under_root_is_case_insensitive_on_windows(monkeypatch):
    """On Windows the slash-normalized subtree check must be
    case-insensitive to preserve the previous ``Path.is_relative_to``
    behaviour on ``WindowsPath`` (and to match NTFS/FAT semantics).

    Regression guard for the Codex review on PR #977: a destination
    passed as ``c:\\photos`` must still be recognised as the parent of
    folder rows scanned as ``C:\\Photos\\sub`` so duplicate-only ingests
    do not leave ``duplicate_folders`` empty.
    """
    import ingest

    monkeypatch.setattr(ingest, "_WINDOWS", True)

    assert ingest._path_under_root(r"C:\Photos\sub\file.jpg", r"c:\photos")
    assert ingest._path_under_root(r"c:\PHOTOS", r"C:\photos")
    assert ingest._path_under_root(r"C:\Photos\Sub", r"c:\photos\sub")
    # A sibling whose case-folded form differs from root must still be
    # rejected so the Windows fold does not over-match.
    assert not ingest._path_under_root(r"C:\Photos2\file.jpg", r"C:\photos")


def test_path_under_root_is_case_sensitive_on_posix(monkeypatch):
    """POSIX hosts keep case-sensitive matching: ``/Photos`` and
    ``/photos`` are distinct directories and the subtree check must
    not collapse them.
    """
    import ingest

    monkeypatch.setattr(ingest, "_WINDOWS", False)

    assert ingest._path_under_root("/photos/sub", "/photos")
    assert not ingest._path_under_root("/Photos/sub", "/photos")
    assert not ingest._path_under_root("/photos/sub", "/Photos")


def test_path_under_root_collapses_dotdot(monkeypatch):
    """``..`` segments must be collapsed before the prefix comparison so a
    candidate like ``/photos/sub/../other`` is recognised as a sibling of
    ``/photos/sub`` rather than a child.
    """
    import ingest

    monkeypatch.setattr(ingest, "_WINDOWS", False)
    # POSIX: forward-slash ``..`` segments collapse via posixpath.normpath.
    assert not ingest._path_under_root("/photos/sub/../other", "/photos/sub")
    assert ingest._path_under_root("/photos/sub/../other", "/photos")

    monkeypatch.setattr(ingest, "_WINDOWS", True)
    # Windows: backslash separators are converted then collapsed.
    assert not ingest._path_under_root(r"C:\dest\sub\..\other", r"C:\dest\sub")
    assert ingest._path_under_root(r"C:\dest\sub\..\other", r"C:\dest")
    # Forward-slash ``..`` segments also collapse on Windows.
    assert ingest._path_under_root("C:/dest/sub/../other", "C:/dest")


def test_path_under_root_scopes_root_relative_to_current_drive_on_windows(
    monkeypatch,
):
    """On Windows, ``/`` and ``\\`` are drive-relative paths meaning the
    *current* drive root (e.g. ``C:\\``), not every drive or UNC share.

    A duplicate-only ingest into ``/`` previously fell into the
    ``root_norm in {"", "/"}`` branch and was accepted by
    ``os.path.isabs(...)`` for any absolute candidate, so folder rows on
    ``D:\\...`` or ``\\\\server\\share\\...`` leaked into
    ``duplicate_folders`` and the follow-up restricted scan could link
    folders outside the selected destination.

    Regression guard for the Codex P2 on PR #977 (discussion r3417096143).
    """
    import ingest

    monkeypatch.setattr(ingest, "_WINDOWS", True)
    # Simulate a Windows process whose current drive is C:, so that
    # ``os.path.abspath('/')`` resolves to ``C:\``. On the POSIX test
    # host abspath would otherwise return ``/`` (which strips back to
    # empty and re-enters the fallback we're trying to test around).
    monkeypatch.setattr(
        ingest.os.path,
        "abspath",
        lambda p: "C:\\" if p in ("/", "\\") else p,
    )

    # Candidates on the current drive are accepted.
    assert ingest._path_under_root(r"C:\photos\foo.jpg", "/")
    assert ingest._path_under_root(r"C:\photos\foo.jpg", "\\")
    assert ingest._path_under_root(r"C:\\", "/")
    # Candidates on a different drive must be rejected.
    assert not ingest._path_under_root(r"D:\photos\foo.jpg", "/")
    assert not ingest._path_under_root(r"D:\photos\foo.jpg", "\\")
    # UNC paths must be rejected — they are not on any local drive root.
    assert not ingest._path_under_root(
        r"\\server\share\photos\foo.jpg", "/"
    )


def test_path_under_root_distinguishes_drive_relative_root_on_windows(
    monkeypatch,
):
    """On Windows, ``C:`` (drive letter and colon, no separator) is a
    drive-relative path meaning the current directory on drive C —
    NOT the root of C drive. Folder rows on ``C:\\Photos\\...`` must
    only be classified as inside a destination given as ``C:`` when
    they actually live under that per-drive cwd. ``C:\\`` (drive root)
    keeps its previous "all of C:" semantics.

    Previously both ``C:`` and ``C:\\`` collapsed to ``c:`` after
    ``posixpath.normpath`` stripped the trailing slash, so the SQL
    prefilter plus ``_path_under_root`` treated rows like
    ``C:\\Photos\\...`` as inside a destination the user gave as ``C:``,
    and duplicate-only imports could return ``duplicate_folders`` from
    the whole C: drive.

    Regression guard for the Codex P2 on PR #977 (discussion r3417302365).
    """
    import ingest

    monkeypatch.setattr(ingest, "_WINDOWS", True)
    # Simulate a Windows process whose per-drive cwd on C: is
    # ``C:\Users\me``. On the POSIX test host abspath would otherwise
    # return ``{cwd}/C:``, which doesn't model the real Windows
    # drive-relative resolution.
    def fake_abspath(p):
        if p == "C:":
            return r"C:\Users\me"
        if p in ("/", "\\"):
            return "C:\\"
        return p
    monkeypatch.setattr(ingest.os.path, "abspath", fake_abspath)

    # ``C:`` resolves to the per-drive cwd; only paths under it are inside.
    assert ingest._path_under_root(r"C:\Users\me\photos\foo.jpg", "C:")
    assert ingest._path_under_root(r"C:\Users\Me\Photos\foo.jpg", "c:")
    # A sibling on the same drive but outside the cwd must be rejected.
    assert not ingest._path_under_root(r"C:\photos\foo.jpg", "C:")
    assert not ingest._path_under_root(r"C:\Users\other\foo.jpg", "C:")

    # ``C:\`` keeps drive-root semantics — every path on C: is inside.
    assert ingest._path_under_root(r"C:\photos\foo.jpg", "C:\\")
    assert ingest._path_under_root(r"C:\Users\me\photos\foo.jpg", "C:\\")
    # But a different drive is still rejected.
    assert not ingest._path_under_root(r"D:\photos\foo.jpg", "C:\\")


@pytest.mark.skipif(
    sys.platform == "win32",
    reason="POSIX-only: monkeypatching ``ingest._WINDOWS = False`` does not "
    "swap ``os.path`` to ``posixpath``, so the fallback "
    "``os.path.isabs(\"/foo\")`` still uses Windows semantics — and on "
    "Python 3.13+ Windows returns False for drive-less paths. The POSIX "
    "branch is exercised by the Ubuntu leg of the CI matrix.",
)
def test_path_under_root_root_slash_still_accepts_absolutes_on_posix(
    monkeypatch,
):
    """POSIX behaviour for root ``/`` is unchanged: every absolute path
    is under it. Only the Windows branch is drive-scoped.
    """
    import ingest

    monkeypatch.setattr(ingest, "_WINDOWS", False)

    assert ingest._path_under_root("/photos/foo.jpg", "/")
    assert ingest._path_under_root("/anywhere/else", "/")
    # Relative candidate (no leading slash) is not under root ``/``.
    assert not ingest._path_under_root("relative/path", "/")


def test_path_under_root_treats_backslash_as_literal_on_posix(monkeypatch):
    """On POSIX, ``\\`` is a valid filename character, not a separator.
    A stored sibling literally named ``photos\\archive`` at the root of
    the destination's parent must NOT be classified as a child of
    ``/photos``; the SQL prefilter would already accept the row, so the
    post-filter prefix check has to reject it.

    Regression guard for the Codex P2 on PR #977 (discussion r3416819572):
    unconditionally converting backslashes to forward slashes was letting
    out-of-tree siblings slip into ``duplicate_folders`` on POSIX hosts.
    """
    import ingest

    monkeypatch.setattr(ingest, "_WINDOWS", False)

    # Sibling literally named "photos\archive" at the same level as
    # "photos" must not be treated as a child of "photos".
    assert not ingest._path_under_root("/photos\\archive", "/photos")
    assert not ingest._path_under_root(
        "/dest/photos\\archive/sub", "/dest/photos"
    )
    # The legitimate child is still matched.
    assert ingest._path_under_root("/photos/archive", "/photos")


def test_ingest_duplicate_folders_matches_case_variant_destination_on_windows(
    tmp_path, monkeypatch
):
    """Stored folder rows with one case variant must still match a
    destination passed with a different case variant when running on
    Windows. Without case-folding the SQL prefilter (``=`` is
    case-sensitive on SQLite) and the post-filter
    ``_path_under_root`` both miss the row and ``duplicate_folders``
    comes back empty, defeating the restricted scan that links the
    existing duplicates to the active workspace.
    """
    import shutil

    import ingest as ingest_mod
    from scanner import scan

    monkeypatch.setattr(ingest_mod, "_WINDOWS", True)

    src = tmp_path / "sd_card"
    library = tmp_path / "Library"
    for d in [src, library]:
        d.mkdir()

    img = Image.new("RGB", (100, 100), color="purple")
    img.save(str(library / "shot.jpg"))

    db = Database(str(tmp_path / "test.db"))
    scan(str(library), db)

    shutil.copy2(str(library / "shot.jpg"), str(src / "shot.jpg"))

    # Pass the destination with a different case from how the folder
    # was scanned. On a real Windows host these resolve to the same
    # NTFS path; on the test host (Linux) the directory still exists
    # under the original case, so we rely on ``Path(...).is_dir()``
    # accepting the canonical-case path that came back from the DB.
    miscased_dst = str(library).lower()
    result = ingest_mod.ingest(
        str(src), miscased_dst, db=db,
        skip_duplicates=True, folder_template="",
    )

    assert result["skipped_duplicate"] == 1
    assert result["copied"] == 0
    dup_folders = result.get("duplicate_folders", [])
    assert str(library) in dup_folders, (
        "case-insensitive Windows match should surface duplicate folder "
        f"{str(library)!r} when destination is passed as {miscased_dst!r}; "
        f"got duplicate_folders={dup_folders!r}"
    )


def test_ingest_duplicate_folders_matches_non_ascii_case_variant_on_windows(
    tmp_path, monkeypatch
):
    """Windows case-folding for the SQL prefilter must be Unicode-aware.

    SQLite's built-in ``LOWER()`` only folds ASCII characters, so a stored
    folder row like ``Älbum`` would stay ``Älbum`` while the Python-side
    destination ``älbum`` lowers via ``str.lower()`` to ``älbum``. Without
    a Unicode-aware SQL ``LOWER`` the prefilter drops the row before the
    ``_path_under_root`` post-filter (which uses Python's Unicode-aware
    folding) ever sees it, leaving ``duplicate_folders`` empty even though
    the hash is skipped.
    """
    import shutil

    import ingest as ingest_mod
    from scanner import scan

    monkeypatch.setattr(ingest_mod, "_WINDOWS", True)

    src = tmp_path / "sd_card"
    # Folder name has a non-ASCII character (Ä) that SQLite's ASCII-only
    # LOWER() would leave untouched.
    library = tmp_path / "Älbum"
    for d in [src, library]:
        d.mkdir()

    img = Image.new("RGB", (100, 100), color="purple")
    img.save(str(library / "shot.jpg"))

    db = Database(str(tmp_path / "test.db"))
    scan(str(library), db)

    shutil.copy2(str(library / "shot.jpg"), str(src / "shot.jpg"))

    # Destination passed with the non-ASCII character in lowercase form.
    # On a case-insensitive Windows filesystem these resolve to the same
    # path; the prefilter must accept the stored row regardless of case.
    miscased_dst = str(library).lower()
    result = ingest_mod.ingest(
        str(src), miscased_dst, db=db,
        skip_duplicates=True, folder_template="",
    )

    assert result["skipped_duplicate"] == 1
    assert result["copied"] == 0
    dup_folders = result.get("duplicate_folders", [])
    assert str(library) in dup_folders, (
        "Unicode-aware case folding should surface duplicate folder "
        f"{str(library)!r} when destination is passed as {miscased_dst!r}; "
        f"got duplicate_folders={dup_folders!r}"
    )


def test_ingest_file_types_filter(tmp_path):
    """Only selected file types are copied."""
    src = tmp_path / "sd_card"
    dst = tmp_path / "nas"
    src.mkdir()
    dst.mkdir()

    Image.new("RGB", (100, 100)).save(str(src / "photo.jpg"))
    with open(str(src / "photo.cr3"), "wb") as f:
        f.write(b"\x00" * 100)

    db = Database(str(tmp_path / "test.db"))
    result = ingest(str(src), str(dst), db=db, file_types="jpeg")

    assert result["copied"] == 1
    assert result["total"] == 1
    # Only JPEG was discovered, raw was filtered out
    copied_jpgs = list(dst.rglob("*.jpg"))
    copied_raws = list(dst.rglob("*.cr3"))
    assert len(copied_jpgs) == 1
    assert len(copied_raws) == 0


def test_ingest_then_scan_end_to_end(tmp_path):
    """Full workflow: ingest from SD card to NAS, then scan the destination."""
    from scanner import scan

    src = tmp_path / "sd_card" / "DCIM" / "100CANON"
    dst = tmp_path / "nas" / "photos"
    src.mkdir(parents=True)
    dst.mkdir(parents=True)

    # Create 3 test photos on "SD card"
    for i in range(3):
        img = Image.new("RGB", (200, 100), color=(i * 80, 100, 100))
        img.save(str(src / f"IMG_{i:04d}.jpg"))
        # Set mtime to different dates
        mtime = datetime(2026, 3, 25 + i, 10, 0, 0).timestamp()
        os.utime(str(src / f"IMG_{i:04d}.jpg"), (mtime, mtime))

    db = Database(str(tmp_path / "test.db"))

    # Step 1: Ingest
    result = ingest(str(src), str(dst), db=db)
    assert result["copied"] == 3
    assert result["failed"] == 0

    # Verify folder structure
    assert (dst / "2026" / "2026-03-25").exists()
    assert (dst / "2026" / "2026-03-26").exists()
    assert (dst / "2026" / "2026-03-27").exists()

    # Step 2: Scan the destination
    scan(str(dst), db)

    photos = db.conn.execute("SELECT * FROM photos ORDER BY timestamp").fetchall()
    assert len(photos) == 3

    # Verify each photo has a file_hash
    for photo in photos:
        assert photo["file_hash"] is not None

    # Step 3: Re-ingest same card — all should be skipped as duplicates
    result2 = ingest(str(src), str(dst), db=db, skip_duplicates=True)
    assert result2["copied"] == 0
    assert result2["skipped_duplicate"] == 3


def test_preview_destination_groups_by_date(tmp_path):
    """Preview groups files into date-based folders."""

    src = tmp_path / "sd_card"
    dst = tmp_path / "nas"
    src.mkdir()
    dst.mkdir()

    # Create 3 photos with different mtimes (2 on same day, 1 different)
    for i, (name, day) in enumerate([
        ("a.jpg", 25), ("b.jpg", 25), ("c.jpg", 26)
    ]):
        img = Image.new("RGB", (100, 100), color=(i * 80, 0, 0))
        img.save(str(src / name))
        mtime = datetime(2026, 3, day, 10, 0, 0).timestamp()
        os.utime(str(src / name), (mtime, mtime))

    result = preview_destination(
        sources=[str(src)],
        destination=str(dst),
        folder_template="%Y/%Y-%m-%d",
    )

    assert result["total_photos"] == 3
    assert result["total_folders"] == 2
    # All folders are new (dst is empty)
    assert result["new_folders"] == 2
    assert result["existing_folders"] == 0

    by_path = {f["path"]: f for f in result["folders"]}
    assert "2026/2026-03-25" in by_path
    assert by_path["2026/2026-03-25"]["count"] == 2
    assert by_path["2026/2026-03-25"]["exists"] is False
    assert by_path["2026/2026-03-25"]["full_path"] == str(dst / "2026" / "2026-03-25")
    assert "2026/2026-03-26" in by_path
    assert by_path["2026/2026-03-26"]["count"] == 1
    destinations = {f["path"]: f for f in result["files"]}
    assert destinations[str(src / "a.jpg")]["folder"] == "2026/2026-03-25"
    assert destinations[str(src / "c.jpg")]["full_folder"] == str(dst / "2026" / "2026-03-26")


def test_preview_destination_reports_template_samples_from_real_dates(tmp_path):
    """The import page labels each folder-template preset with an example.

    That example must come from the files actually being imported — it used
    to be a hardcoded ``2026-07-12`` copied from a test fixture, which
    contradicted the resulting-folders list rendered right below it.
    """
    from ingest import FOLDER_TEMPLATE_PRESETS, IMPORT_FILE_TYPE_TEMPLATES

    src = tmp_path / "sd_card"
    dst = tmp_path / "nas"
    src.mkdir()
    dst.mkdir()

    # Later file first: the earliest capture time must win, so the sample
    # matches the first folder the preview lists.
    for name, day in (("late.jpg", 26), ("early.jpg", 25)):
        Image.new("RGB", (100, 100)).save(str(src / name))
        mtime = datetime(2026, 3, day, 10, 0, 0).timestamp()
        os.utime(str(src / name), (mtime, mtime))

    result = preview_destination(
        sources=[str(src)],
        destination=str(dst),
        folder_template="%Y/%Y-%m-%d",
    )

    samples = result["template_samples"]["samples"]
    assert set(samples) == set(FOLDER_TEMPLATE_PRESETS + IMPORT_FILE_TYPE_TEMPLATES)
    assert samples["{file_type}/%Y/%Y-%m-%d"] == "JPEG/2026/2026-03-25"
    assert samples["%Y/%Y-%m-%d"] == "2026/2026-03-25"
    assert samples["%Y-%m-%d"] == "2026-03-25"
    assert samples["%Y/%m"] == "2026/03"
    assert samples["%Y"] == "2026"
    # The example names a folder the import really creates, and it is the
    # first one the preview lists.
    assert samples["%Y/%Y-%m-%d"] == result["folders"][0]["path"]


def test_preview_destination_template_samples_say_unsorted_when_undated(
    tmp_path, monkeypatch
):
    """With no usable capture time the files go to ``unsorted`` — the label
    says so instead of inventing a date."""
    import ingest as ingest_module

    src = tmp_path / "sd_card"
    dst = tmp_path / "nas"
    src.mkdir()
    dst.mkdir()
    Image.new("RGB", (100, 100)).save(str(src / "a.jpg"))

    monkeypatch.setattr(
        ingest_module, "_source_file_timestamps",
        lambda files, capture_times=None: {f: None for f in files},
    )

    result = preview_destination(
        sources=[str(src)], destination=str(dst), folder_template="%Y-%m-%d",
    )

    from ingest import FOLDER_TEMPLATE_PRESETS

    samples = result["template_samples"]["samples"]
    assert {samples[t] for t in FOLDER_TEMPLATE_PRESETS} == {"unsorted"}
    assert samples["{file_type}/%Y/%Y-%m-%d"] == "JPEG/unsorted"
    assert samples["{file_type}"] == "JPEG"
    assert result["template_samples"]["dated_count"] == 0


def test_folder_template_samples_skips_templates_that_cannot_render(tmp_path):
    """An unsafe preset never yields a label rather than raising and taking
    the whole preview down with it."""
    from ingest import folder_template_samples

    result = folder_template_samples(
        [datetime(2026, 3, 25, 10, 0, 0)],
        templates=("%Y-%m-%d", "../%Y"),
    )

    assert result["samples"] == {"%Y-%m-%d": "2026-03-25"}
    assert result["sample_date"] == "2026-03-25T10:00:00"


def test_preview_destination_uses_metadata_dates_when_lightweight_exif_fails(
    tmp_path, monkeypatch
):
    """Preview keeps capture-date folders when ExifTool has the date."""
    import grouping
    import import_dedup as import_dedup_module
    import metadata as metadata_module

    src = tmp_path / "sd_card"
    dst = tmp_path / "nas"
    src.mkdir()
    dst.mkdir()

    for name in ("a.jpg", "b.jpg"):
        Image.new("RGB", (100, 100)).save(str(src / name))
        mtime = datetime(2026, 3, 30, 12, 0, 0).timestamp()
        os.utime(str(src / name), (mtime, mtime))

    monkeypatch.setattr(
        import_dedup_module, "read_exif_clock", lambda _path: grouping.ExifClock(None, None, None)
    )

    def fake_extract_metadata(paths, restricted_tags=None):
        return {
            str(src / "a.jpg"): {"EXIF": {"DateTimeOriginal": "2026:03:25 10:00:00"}},
            str(src / "b.jpg"): {"EXIF": {"DateTimeOriginal": "2026:03:26 10:00:00"}},
        }

    monkeypatch.setattr(metadata_module, "extract_metadata", fake_extract_metadata)

    result = preview_destination(
        sources=[str(src)],
        destination=str(dst),
        folder_template="%Y/%Y-%m-%d",
    )

    by_path = {f["path"]: f for f in result["folders"]}
    assert result["total_folders"] == 2
    assert by_path["2026/2026-03-25"]["count"] == 1
    assert by_path["2026/2026-03-26"]["count"] == 1
    assert "2026/2026-03-30" not in by_path


def test_preview_destination_detects_existing_folders(tmp_path):
    """Preview marks folders that already exist on disk."""

    src = tmp_path / "sd_card"
    dst = tmp_path / "nas"
    src.mkdir()
    dst.mkdir()

    img = Image.new("RGB", (100, 100))
    img.save(str(src / "photo.jpg"))
    mtime = datetime(2026, 3, 25, 10, 0, 0).timestamp()
    os.utime(str(src / "photo.jpg"), (mtime, mtime))

    # Pre-create the destination folder
    (dst / "2026" / "2026-03-25").mkdir(parents=True)

    result = preview_destination(
        sources=[str(src)],
        destination=str(dst),
        folder_template="%Y/%Y-%m-%d",
    )

    assert result["existing_folders"] == 1
    assert result["new_folders"] == 0
    assert result["folders"][0]["exists"] is True


def test_preview_destination_custom_template(tmp_path):
    """Preview respects custom folder template."""

    src = tmp_path / "sd_card"
    dst = tmp_path / "nas"
    src.mkdir()
    dst.mkdir()

    img = Image.new("RGB", (100, 100))
    img.save(str(src / "photo.jpg"))
    mtime = datetime(2026, 3, 25, 10, 0, 0).timestamp()
    os.utime(str(src / "photo.jpg"), (mtime, mtime))

    result = preview_destination(
        sources=[str(src)],
        destination=str(dst),
        folder_template="%Y/%m",
    )

    assert result["folders"][0]["path"] == "2026/03"


def test_preview_destination_flat_template(tmp_path):
    """Empty template means files go directly in destination root."""

    src = tmp_path / "sd_card"
    dst = tmp_path / "nas"
    src.mkdir()
    dst.mkdir()

    img = Image.new("RGB", (100, 100))
    img.save(str(src / "photo.jpg"))

    result = preview_destination(
        sources=[str(src)],
        destination=str(dst),
        folder_template="",
    )

    assert result["total_folders"] == 1
    assert result["folders"][0]["path"] == "."
    assert result["folders"][0]["full_path"] == str(dst)
    # dst itself exists, so flat folder should show exists=True
    assert result["folders"][0]["exists"] is True


def test_preview_destination_multiple_sources(tmp_path):
    """Preview aggregates files from multiple source folders."""

    src1 = tmp_path / "card1"
    src2 = tmp_path / "card2"
    dst = tmp_path / "nas"
    src1.mkdir()
    src2.mkdir()
    dst.mkdir()

    mtime = datetime(2026, 3, 25, 10, 0, 0).timestamp()
    for src_dir, name in [(src1, "a.jpg"), (src2, "b.jpg")]:
        img = Image.new("RGB", (100, 100))
        img.save(str(src_dir / name))
        os.utime(str(src_dir / name), (mtime, mtime))

    result = preview_destination(
        sources=[str(src1), str(src2)],
        destination=str(dst),
        folder_template="%Y/%Y-%m-%d",
    )

    assert result["total_photos"] == 2
    assert result["total_folders"] == 1
    assert result["folders"][0]["count"] == 2


def test_ingest_file_type_paths_match_preview_and_staging_checks(tmp_path):
    from local_processing import archive_conflict_report, existing_archive_bytes

    src, dst = tmp_path / "card", tmp_path / "archive"
    _create_test_files(str(src), ["photo.jpg", "photo.nef"])
    template = "{file_type}"
    preview = preview_destination([str(src)], str(dst), template)
    assert {f["path"] for f in preview["folders"]} == {"JPEG", "RAW"}
    with Database(str(tmp_path / "test.db")) as db:
        result = ingest(str(src), str(dst), db=db, folder_template=template, skip_duplicates=False)
        assert result["copied"] == 2
    files = discover_source_files(str(src))
    assert existing_archive_bytes(str(dst), files, folder_template=template) == sum(f.stat().st_size for f in files)
    (dst / "RAW/photo.nef").write_bytes(b"partial")
    conflicts = archive_conflict_report(str(dst), files, folder_template=template, indexed_paths=set())
    assert str(dst / "RAW/photo.nef") in conflicts["partial"]


@pytest.mark.parametrize("state", ["missing", "changed", "on card"])
def test_ingest_requires_a_live_off_card_duplicate(tmp_path, state):
    from scanner import scan

    card, archive = tmp_path / "card", tmp_path / "archive"
    card.mkdir()
    archive.mkdir()
    photo = card / "bird.jpg"
    Image.new("RGB", (16, 16), "blue").save(photo)
    db = Database(str(tmp_path / "test.db"))
    if state == "on card":
        scan(str(card), db)
    else:
        twin = archive / "twin.jpg"
        twin.write_bytes(photo.read_bytes())
        scan(str(archive), db)
        if state == "missing":
            twin.unlink()
        else:
            twin.write_bytes(b"x" * photo.stat().st_size)
    result = ingest(str(card), str(archive), db, verify_by_hash=True)
    assert result["copied"] == 1
    assert result["skipped_duplicate"] == 0
    assert next(archive.rglob("bird.jpg")).read_bytes() == photo.read_bytes()
