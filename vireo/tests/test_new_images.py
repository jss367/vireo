import os
import sys

from testing.waits import synchronization_timeout

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

import pytest
from db import Database
from new_images import get_new_images_for_workspace
from PIL import Image
from scanner import ScanOptions
from services import catalog_deletion, photo_ingest, workspace_folders, workspace_lifecycle


def _touch_image(path):
    """Create a real 1x1 JPEG at path."""
    os.makedirs(os.path.dirname(path), exist_ok=True)
    Image.new("RGB", (1, 1), "white").save(path, "JPEG")


@pytest.fixture(autouse=True)
def _clear_shared_new_images_cache():
    from new_images_cache import get_shared_cache
    get_shared_cache().clear()
    yield
    get_shared_cache().clear()


@pytest.fixture
def db_with_workspace(tmp_path):
    db = Database(str(tmp_path / "test.db"))
    ws_id = db.ensure_default_workspace()
    db.commit()
    db.set_active_workspace(ws_id)
    return db, ws_id, tmp_path


def test_count_new_images_detects_unscanned_files(db_with_workspace):
    db, ws_id, tmp_path = db_with_workspace
    root = tmp_path / "USA2026"
    _touch_image(str(root / "IMG_0001.JPG"))
    _touch_image(str(root / "IMG_0002.JPG"))
    workspace_folders.add_folder(db, str(root), name="USA2026")

    from new_images import count_new_images_for_workspace
    result = count_new_images_for_workspace(db, ws_id)

    assert result["new_count"] == 2
    assert len(result["per_root"]) == 1
    assert result["per_root"][0]["new_count"] == 2
    assert len(result["sample"]) == 2


def test_count_new_images_deduplicates_repeated_walk_entries(
    db_with_workspace, monkeypatch
):
    """SMB mounts may repeat exact names from one directory listing."""
    import new_images
    from new_images import count_new_images_for_workspace

    db, ws_id, tmp_path = db_with_workspace
    root = tmp_path / "USA2026"
    photo = root / "IMG_0001.JPG"
    _touch_image(str(photo))
    workspace_folders.add_folder(db, str(root), name="USA2026")

    def duplicate_walk(_root, **_kwargs):
        yield str(root), [], ["IMG_0001.JPG", "IMG_0001.JPG", "IMG_0001.JPG"]

    monkeypatch.setattr(new_images, "safe_scan_walk", duplicate_walk)

    result = count_new_images_for_workspace(db, ws_id, sample_limit=None)

    assert result["new_count"] == 1
    assert result["per_root"][0]["new_count"] == 1
    assert result["sample"] == [str(photo)]


def _record_staged_source(db, source, local):
    """A local_folder_mappings root row as Work Locally staging writes it."""
    fid = workspace_folders.add_folder(db, str(local), name=os.path.basename(str(local)),
                        link_to_workspace=False)
    db.conn.execute(
        "INSERT INTO local_folders (root_folder_id, state, created_at) "
        "VALUES (?, 'active', 0)", (fid,),
    )
    db.conn.execute(
        "INSERT INTO local_folder_mappings "
        "(root_folder_id, folder_id, source_path, local_path, is_root) "
        "VALUES (?, ?, ?, ?, 1)", (fid, fid, str(source), str(local)),
    )
    db.conn.commit()


def test_count_new_images_prunes_nested_staged_source_and_reports_it(
    db_with_workspace,
):
    """A staged source anywhere below a root is pruned before the walk
    descends into it, and named in ``local_copy_excluded`` / ``per_root``."""
    from new_images import count_new_images_for_workspace

    db, ws_id, tmp_path = db_with_workspace
    root = tmp_path / "archive"
    staged = root / "2024" / "05-01"
    _touch_image(str(staged / "deep" / "IMG_STAGED.JPG"))
    _touch_image(str(root / "2024" / "06-01" / "IMG_NEW.JPG"))
    workspace_folders.add_folder(db, str(root), name="archive")
    _record_staged_source(db, staged, tmp_path / "local" / "05-01")

    result = count_new_images_for_workspace(db, ws_id, sample_limit=None)

    assert result["sample"] == [str(root / "2024" / "06-01" / "IMG_NEW.JPG")]
    assert result["new_count"] == 1
    assert result["local_copy_excluded"] == [str(staged)]
    assert result["per_root"][0]["local_copy_excluded"] == [str(staged)]


def test_count_new_images_skips_root_inside_staged_source(db_with_workspace):
    """A root that itself lies inside a staged source is not walked."""
    from new_images import count_new_images_for_workspace

    db, ws_id, tmp_path = db_with_workspace
    staged = tmp_path / "archive" / "2024-05-01"
    root = staged / "sub"
    _touch_image(str(root / "IMG_0001.JPG"))
    workspace_folders.add_folder(db, str(root), name="sub")
    _record_staged_source(db, staged, tmp_path / "local" / "2024-05-01")

    result = count_new_images_for_workspace(db, ws_id, sample_limit=None)

    assert result["new_count"] == 0
    assert result["sample"] == []
    assert result["local_copy_excluded"] == [str(root)]


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX symlinks required")
def test_count_new_images_ignores_broken_symlinks(db_with_workspace):
    """A dangling *.jpg symlink must not be counted as a "new image".

    The os.walk path lists broken symlinks in `filenames`; the scanner
    refuses to ingest them, so counting them inflates the banner with
    files no scan can clear.
    """
    db, ws_id, tmp_path = db_with_workspace
    root = tmp_path / "USA2026"
    _touch_image(str(root / "real.jpg"))
    workspace_folders.add_folder(db, str(root), name="USA2026")
    os.symlink(
        str(root / "missing-target.jpg"),
        str(root / "broken.jpg"),
    )

    from new_images import count_new_images_for_workspace
    result = count_new_images_for_workspace(db, ws_id)

    assert result["new_count"] == 1
    assert all("broken.jpg" not in p for p in result["sample"])


def test_count_new_images_skips_excluded_root_itself(db_with_workspace):
    """A configured root that *is* an other-app data bundle is reported as 0.

    prune_scan_dirs only filters children; without a root-level guard
    os.walk would still open ``Photos Library.photoslibrary`` and inflate
    the banner with managed images the scanner will never ingest, plus
    trip the macOS TCC prompt this guard exists to avoid.
    """
    db, ws_id, tmp_path = db_with_workspace
    bundle = tmp_path / "Photos Library.photoslibrary"
    _touch_image(str(bundle / "originals" / "managed.jpg"))
    workspace_folders.add_folder(db, str(bundle), name="Photos Library.photoslibrary")

    from new_images import count_new_images_for_workspace
    result = count_new_images_for_workspace(db, ws_id)

    assert result["new_count"] == 0
    assert result["sample"] == []
    assert len(result["per_root"]) == 1
    assert result["per_root"][0]["new_count"] == 0


def test_count_new_images_skips_root_nested_in_excluded_bundle(db_with_workspace):
    """A configured root that *sits inside* an excluded bundle is reported as 0.

    A leaf-only check would let ``.../Photos Library.photoslibrary/originals``
    through (the leaf ``originals`` looks innocuous) and the banner would
    inflate with managed images the scanner will never ingest — and re-trip
    the macOS TCC prompt this guard exists to avoid. The root guard must
    look at every ancestor, not just the leaf.
    """
    db, ws_id, tmp_path = db_with_workspace
    nested = tmp_path / "Photos Library.photoslibrary" / "originals"
    _touch_image(str(nested / "0" / "managed.jpg"))
    workspace_folders.add_folder(db, str(nested), name="originals")

    from new_images import count_new_images_for_workspace
    result = count_new_images_for_workspace(db, ws_id)

    assert result["new_count"] == 0
    assert result["sample"] == []
    assert len(result["per_root"]) == 1
    assert result["per_root"][0]["new_count"] == 0


def test_count_new_images_rejects_excluded_root_before_statting(
    db_with_workspace, monkeypatch
):
    """The bundle guard must run BEFORE ``os.path.isdir`` on each root.

    ``isdir`` follows symlinks and stat's the target, which alone trips
    the macOS TCC prompt for a directly selected bundle or a symlink to
    one. Fails the test if ``os.path.isdir`` is called on a path the
    exclusion check covers — if the order is wrong, the stat sneaks in
    before the guard returns.
    """
    from image_loader import is_excluded_scan_path
    from new_images import count_new_images_for_workspace

    real_isdir = os.path.isdir

    def guarded_isdir(path):
        if is_excluded_scan_path(path):
            raise AssertionError(
                f"os.path.isdir called on excluded path before guard: {path}"
            )
        return real_isdir(path)

    monkeypatch.setattr(os.path, "isdir", guarded_isdir)

    db, ws_id, tmp_path = db_with_workspace
    bundle = tmp_path / "Photos Library.photoslibrary"
    _touch_image(str(bundle / "originals" / "managed.jpg"))
    workspace_folders.add_folder(db, str(bundle), name="Photos Library.photoslibrary")

    result = count_new_images_for_workspace(db, ws_id)
    assert result["new_count"] == 0


def test_count_new_images_returns_all_paths_when_sample_limit_is_none(tmp_path):
    # Set up a workspace with 10 new files on disk.
    db = Database(str(tmp_path / "test.db"))
    folder = tmp_path / "photos"
    folder.mkdir()
    workspace_folders.add_folder(db, str(folder))
    for i in range(10):
        _touch_image(folder / f"IMG_{i:03d}.JPG")

    from new_images import count_new_images_for_workspace
    result = count_new_images_for_workspace(
        db, db._active_workspace_id, sample_limit=None
    )
    assert result["new_count"] == 10
    assert len(result["sample"]) == 10


def test_count_new_images_no_double_counting_with_nested_linked_folders(db_with_workspace):
    """Nested subfolders auto-linked to workspace_folders must not cause double-counting."""
    db, ws_id, tmp_path = db_with_workspace
    root = tmp_path / "USA2026"
    nested = root / "day1"
    deep = nested / "raw"
    _touch_image(str(deep / "IMG_0001.JPG"))  # one unscanned file, three levels deep

    # Register root AND the intermediate dirs as workspace_folders (mirrors what
    # the scanner's Database.add_folder does for every discovered subdirectory).
    root_id = workspace_folders.add_folder(db, str(root), name="USA2026")
    nested_id = workspace_folders.add_folder(db, str(nested), name="day1", parent_id=root_id)
    workspace_folders.add_folder(db, str(deep), name="raw", parent_id=nested_id)

    from new_images import count_new_images_for_workspace
    result = count_new_images_for_workspace(db, ws_id)

    assert result["new_count"] == 1, (
        f"Expected 1 new image, got {result['new_count']}. "
        f"per_root={result['per_root']}"
    )
    # Only the top-level root should appear in per_root.
    assert len(result["per_root"]) == 1
    assert result["per_root"][0]["path"] == str(root)


def test_mapped_roots_excludes_folder_with_any_linked_ancestor(db_with_workspace):
    """A folder is a root only if *no* ancestor at any depth is linked — not
    just its immediate parent. Without this, a scenario like:

        /A       linked
        /A/B     unlinked (intermediate)
        /A/B/C   linked

    would treat both /A and /A/B/C as roots (because /A/B, C's immediate
    parent, is not linked) and os.walk'ing both would double-count every file
    under /A/B/C.
    """
    db, ws_id, tmp_path = db_with_workspace

    a = tmp_path / "A"
    b = a / "B"
    c = b / "C"
    _touch_image(str(c / "IMG_0001.JPG"))

    # Register the full chain against the workspace, then unlink the
    # intermediate /A/B so only /A and /A/B/C remain linked.
    a_id = workspace_folders.add_folder(db, str(a), name="A")
    b_id = workspace_folders.add_folder(db, str(b), name="B", parent_id=a_id)
    workspace_folders.add_folder(db, str(c), name="C", parent_id=b_id)
    workspace_folders.remove_workspace_folder(db, ws_id, b_id)

    from new_images import count_new_images_for_workspace
    result = count_new_images_for_workspace(db, ws_id)

    assert result["new_count"] == 1, (
        f"Expected 1 new image (must not double-count across /A and /A/B/C), "
        f"got {result['new_count']}. per_root={result['per_root']}"
    )
    assert len(result["per_root"]) == 1, (
        f"Only the true root /A should walk; per_root={result['per_root']}"
    )
    assert result["per_root"][0]["path"] == str(a), (
        f"Root path should be /A, got {result['per_root'][0]['path']!r}"
    )


def test_import_into_archive_base_does_not_surface_siblings_as_new(db_with_workspace):
    """End-to-end regression for the archive-base over-scope bug.

    Importing into a destination base that already holds a large archive
    (``USA/`` with many shoot folders) used to promote ``USA`` to a workspace
    root, so the new-images detector walked every un-imported shoot under it
    and reported the whole archive as "new". After scoping roots to the
    imported leaf folders, only genuinely-new files inside those leaves count.
    """
    from new_images import count_new_images_for_workspace
    from scanner import scan

    db, ws_id, tmp_path = db_with_workspace
    base = tmp_path / "USA"
    imported = base / "2026-06-22"
    sibling = base / "2026-01-01"          # pre-existing, never imported
    _touch_image(str(imported / "IMG_0001.JPG"))
    _touch_image(str(imported / "IMG_0002.JPG"))
    _touch_image(str(sibling / "OLD_0001.JPG"))

    # Mirror a templated copy-import: scan the base but restrict ingestion to
    # the one subfolder the import wrote into.
    scan(str(base), db, options=ScanOptions(restrict_dirs=[str(imported)]))

    # Nothing on disk is unaccounted for within the imported root.
    result = count_new_images_for_workspace(db, ws_id)
    assert result["new_count"] == 0, (
        f"The un-imported sibling shoot must NOT be surfaced as new; "
        f"got {result['new_count']}. per_root={result['per_root']}"
    )
    assert [r["path"] for r in result["per_root"]] == [str(imported)], (
        f"Only the imported leaf should be walked; per_root={result['per_root']}"
    )

    # A genuinely new file dropped into the imported root is still detected,
    # while a new file in the un-imported sibling is correctly ignored.
    _touch_image(str(imported / "IMG_0003.JPG"))
    _touch_image(str(sibling / "OLD_0002.JPG"))
    result2 = count_new_images_for_workspace(db, ws_id)
    assert result2["new_count"] == 1, (
        f"Only the new file inside the imported root should count; "
        f"got {result2['new_count']}. per_root={result2['per_root']}"
    )


def test_progress_callback_fires_during_walk_and_on_completion(db_with_workspace):
    """count_new_images_for_workspace must invoke an optional progress_callback
    while walking and once at the end, so the new-images job entry can stream
    a live ``files checked / new found`` counter.

    We disable throttling (``progress_every=1``) so the test sees a callback per
    file and can assert monotonic counts; the production caller passes a larger
    interval to keep event volume bounded.
    """
    db, ws_id, tmp_path = db_with_workspace
    root = tmp_path / "shoot"
    for i in range(3):
        _touch_image(str(root / f"IMG_{i:03d}.JPG"))
    workspace_folders.add_folder(db, str(root), name="shoot")

    events = []

    def cb(files_checked, new_found):
        events.append((files_checked, new_found))

    from new_images import count_new_images_for_workspace
    result = count_new_images_for_workspace(
        db, ws_id, progress_callback=cb, progress_every=1,
    )

    assert result["new_count"] == 3
    assert events, "progress_callback was never invoked"
    # Counters must be monotonic non-decreasing.
    for prev, nxt in zip(events, events[1:], strict=False):
        assert nxt[0] >= prev[0]
        assert nxt[1] >= prev[1]
    # Final event reflects the totals so the UI can show a clean end state.
    assert events[-1] == (3, 3)


def test_progress_callback_throttled_by_progress_every(db_with_workspace):
    """With progress_every=N, the callback fires every N files plus one final
    call. Keeps event volume sane on 25k-file libraries.
    """
    db, ws_id, tmp_path = db_with_workspace
    root = tmp_path / "shoot"
    for i in range(5):
        _touch_image(str(root / f"IMG_{i:03d}.JPG"))
    workspace_folders.add_folder(db, str(root), name="shoot")

    events = []
    from new_images import count_new_images_for_workspace
    count_new_images_for_workspace(
        db, ws_id,
        progress_callback=lambda c, n: events.append((c, n)),
        progress_every=2,
    )

    # 5 files at every-2 throttling => mid-walk events at ~2,4 plus a final
    # event with totals (5, 5). We don't pin the exact mid-walk count list
    # because filesystem ordering is platform-dependent; the contract is
    # "at most one event per progress_every files, plus one final".
    assert events, "progress_callback was never invoked"
    assert events[-1] == (5, 5)
    # No more than ceil(5/2) intermediate + 1 final = 4 total events.
    assert len(events) <= 4


def test_count_new_images_works_without_progress_callback(db_with_workspace):
    """Backwards-compatible: callers that don't pass progress_callback still work."""
    db, ws_id, tmp_path = db_with_workspace
    root = tmp_path / "shoot"
    _touch_image(str(root / "IMG_001.JPG"))
    workspace_folders.add_folder(db, str(root), name="shoot")

    from new_images import count_new_images_for_workspace
    result = count_new_images_for_workspace(db, ws_id)
    assert result["new_count"] == 1


def test_count_new_images_basename_collision_across_subdirs(db_with_workspace):
    db, ws_id, tmp_path = db_with_workspace
    root = tmp_path / "shoot"
    _touch_image(str(root / "day1" / "IMG_0001.JPG"))
    _touch_image(str(root / "day2" / "IMG_0001.JPG"))
    root_id = workspace_folders.add_folder(db, str(root), name="shoot")

    # Ingest only day1's IMG_0001.JPG.
    day1_id = workspace_folders.add_folder(db, str(root / "day1"), name="day1", parent_id=root_id)
    photo_ingest.add_photo(
        db, folder_id=day1_id, filename="IMG_0001.JPG", extension=".JPG",
        file_size=1, file_mtime=0.0,
    )

    from new_images import count_new_images_for_workspace
    result = count_new_images_for_workspace(db, ws_id)

    assert result["new_count"] == 1  # day2's IMG_0001.JPG is the only new one
    assert any("day2" in s for s in result["sample"])


def test_count_new_images_reports_jpg_until_it_is_attached_to_existing_raw(
    db_with_workspace,
):
    """A JPG sitting next to an already-imported RAW with the same basename
    is a meaningful newly-available display source. It should appear once in
    New Images, then disappear after scanning records ``companion_path``.
    """
    db, ws_id, tmp_path = db_with_workspace
    root = tmp_path / "shoot"
    # NEF is already in the database; the .jpg sidecar is on disk only.
    _touch_image(str(root / "_D851928.jpg"))
    root_id = workspace_folders.add_folder(db, str(root), name="shoot")
    photo_id = photo_ingest.add_photo(
        db, folder_id=root_id, filename="_D851928.NEF", extension=".nef",
        file_size=1, file_mtime=0.0,
    )

    from new_images import count_new_images_for_workspace
    result = count_new_images_for_workspace(db, ws_id)

    assert result["new_count"] == 1
    assert result["sample"] == [str(root / "_D851928.jpg")]

    db.conn.execute(
        "UPDATE photos SET companion_path='_D851928.jpg' WHERE id=?",
        (photo_id,),
    )
    db.conn.commit()
    attached = count_new_images_for_workspace(db, ws_id)
    assert attached["new_count"] == 0


def test_count_new_images_reports_jpg_companion_for_all_raw_extensions(db_with_workspace):
    """Every supported RAW format gets the same discoverable companion flow."""
    db, ws_id, tmp_path = db_with_workspace
    root = tmp_path / "shoot"
    raw_exts = [".nef", ".cr2", ".cr3", ".arw", ".raf", ".dng", ".rw2", ".orf"]
    root_id = workspace_folders.add_folder(db, str(root), name="shoot")
    for i, ext in enumerate(raw_exts):
        stem = f"IMG_{i:04d}"
        _touch_image(str(root / f"{stem}.jpg"))
        photo_ingest.add_photo(
            db, folder_id=root_id, filename=f"{stem}{ext.upper()}", extension=ext,
            file_size=1, file_mtime=0.0,
        )

    from new_images import count_new_images_for_workspace
    result = count_new_images_for_workspace(db, ws_id)

    assert result["new_count"] == len(raw_exts)


def test_count_new_images_reports_long_jpeg_extension_companion(db_with_workspace):
    """``.jpeg`` gets the same one-time discovery behavior as ``.jpg``."""
    db, ws_id, tmp_path = db_with_workspace
    root = tmp_path / "shoot"
    _touch_image(str(root / "IMG_0001.jpeg"))
    root_id = workspace_folders.add_folder(db, str(root), name="shoot")
    photo_ingest.add_photo(
        db, folder_id=root_id, filename="IMG_0001.CR3", extension=".cr3",
        file_size=1, file_mtime=0.0,
    )

    from new_images import count_new_images_for_workspace
    result = count_new_images_for_workspace(db, ws_id)

    assert result["new_count"] == 1


def test_count_new_images_counts_jpg_without_raw_companion(db_with_workspace):
    """A JPG with no matching RAW in the database is genuinely new — the
    suppression must NOT swallow it."""
    db, ws_id, tmp_path = db_with_workspace
    root = tmp_path / "shoot"
    _touch_image(str(root / "IMG_0001.jpg"))
    workspace_folders.add_folder(db, str(root), name="shoot")
    # No photos added — workspace is empty.

    from new_images import count_new_images_for_workspace
    result = count_new_images_for_workspace(db, ws_id)

    assert result["new_count"] == 1
    assert result["sample"] == [str(root / "IMG_0001.jpg")]


def test_count_new_images_counts_raw_alongside_existing_jpg(db_with_workspace):
    """Asymmetric: only JPG-paired-with-existing-RAW is suppressed. A new
    RAW alongside an already-imported JPG with the same stem is still a
    new image (the scanner will pair them but keep the RAW as primary —
    so the user genuinely needs to ingest it)."""
    db, ws_id, tmp_path = db_with_workspace
    root = tmp_path / "shoot"
    _touch_image(str(root / "IMG_0001.NEF"))
    root_id = workspace_folders.add_folder(db, str(root), name="shoot")
    photo_ingest.add_photo(
        db, folder_id=root_id, filename="IMG_0001.jpg", extension=".jpg",
        file_size=1, file_mtime=0.0,
    )

    from new_images import count_new_images_for_workspace
    result = count_new_images_for_workspace(db, ws_id)

    assert result["new_count"] == 1, (
        "Asymmetric suppression: a new RAW next to an existing JPG must "
        "still appear as new — the scanner will promote the RAW to primary."
    )


def test_count_new_images_jpg_companion_in_different_folder_is_new(db_with_workspace):
    """Pairing matches on (folder, stem), not stem alone. A JPG in a
    different folder than the RAW with the same stem must still count as
    new — the scanner won't pair them across folders either."""
    db, ws_id, tmp_path = db_with_workspace
    root = tmp_path / "shoot"
    day1 = root / "day1"
    day2 = root / "day2"
    _touch_image(str(day2 / "IMG_0001.jpg"))
    root_id = workspace_folders.add_folder(db, str(root), name="shoot")
    day1_id = workspace_folders.add_folder(db, str(day1), name="day1", parent_id=root_id)
    workspace_folders.add_folder(db, str(day2), name="day2", parent_id=root_id)
    photo_ingest.add_photo(
        db, folder_id=day1_id, filename="IMG_0001.NEF", extension=".nef",
        file_size=1, file_mtime=0.0,
    )

    from new_images import count_new_images_for_workspace
    result = count_new_images_for_workspace(db, ws_id)

    assert result["new_count"] == 1
    assert any("day2" in s for s in result["sample"])


def test_db_get_new_images_for_workspace_caches_result(db_with_workspace, monkeypatch):
    db, ws_id, tmp_path = db_with_workspace
    root = tmp_path / "shoot"
    _touch_image(str(root / "IMG_0001.JPG"))
    workspace_folders.add_folder(db, str(root), name="shoot")

    calls = [0]
    import new_images
    real = new_images.count_new_images_for_workspace

    def counting_wrapper(*args, **kwargs):
        calls[0] += 1
        return real(*args, **kwargs)

    monkeypatch.setattr(new_images, "count_new_images_for_workspace", counting_wrapper)

    r1 = get_new_images_for_workspace(db, ws_id)
    r2 = get_new_images_for_workspace(db, ws_id)
    assert r1 == r2
    assert calls[0] == 1  # second call served from cache


def test_invalidate_cache_for_shared_folder_across_workspaces(tmp_path):
    """If workspaces A and B both link folder F, a scan of F must clear both caches."""
    db = Database(str(tmp_path / "test.db"))
    ws_a = db.ensure_default_workspace()
    ws_b = db.create_workspace("B")
    db.commit()

    # Link the same folder into both workspaces.
    db.set_active_workspace(ws_a)
    root = tmp_path / "shared"
    _touch_image(str(root / "IMG.JPG"))
    root_id = workspace_folders.add_folder(db, str(root), name="shared")
    db.set_active_workspace(ws_b)
    workspace_folders.add_workspace_folder(db, ws_b, root_id)

    # Prime both caches.
    db.set_active_workspace(ws_a)
    get_new_images_for_workspace(db, ws_a)
    get_new_images_for_workspace(db, ws_b)
    assert db._new_images_cache.get(db._db_path, ws_a) is not None
    assert db._new_images_cache.get(db._db_path, ws_b) is not None

    # Scan completes for folder root_id.
    db.invalidate_new_images_cache_for_folders([root_id])

    assert db._new_images_cache.get(db._db_path, ws_a) is None
    assert db._new_images_cache.get(db._db_path, ws_b) is None


def test_scan_job_invalidates_cache(db_with_workspace):
    """After a successful scan, the cached new_count must be re-computed on next read."""
    db, ws_id, tmp_path = db_with_workspace
    root = tmp_path / "shoot"
    _touch_image(str(root / "a.JPG"))
    root_id = workspace_folders.add_folder(db, str(root), name="shoot")

    # Prime cache with current state (1 new).
    r1 = get_new_images_for_workspace(db, ws_id)
    assert r1["new_count"] == 1

    # Simulate a scan by inserting the photo row and invalidating.
    photo_ingest.add_photo(db, folder_id=root_id, filename="a.JPG", extension=".JPG",
                 file_size=1, file_mtime=0.0)
    db.invalidate_new_images_cache_for_folders([root_id])

    r2 = get_new_images_for_workspace(db, ws_id)
    assert r2["new_count"] == 0


def test_two_database_instances_share_cache(tmp_path):
    db_a = Database(str(tmp_path / "test.db"))
    ws_id = db_a.ensure_default_workspace()
    db_a.commit()
    db_a.set_active_workspace(ws_id)
    root = tmp_path / "shoot"
    os.makedirs(root, exist_ok=True)
    Image.new("RGB", (1, 1), "white").save(str(root / "a.JPG"), "JPEG")
    workspace_folders.add_folder(db_a, str(root), name="shoot")
    get_new_images_for_workspace(db_a, ws_id)  # populates shared cache

    # A second Database instance (simulating a different thread / request)
    db_b = Database(str(tmp_path / "test.db"))
    assert db_b._new_images_cache.get(db_b._db_path, ws_id) is not None, (
        "Second Database should see cache populated by the first"
    )


def test_cache_does_not_share_across_different_db_paths(tmp_path):
    """Two Database instances opened against *different* SQLite files must NOT
    read each other's cache. Both databases auto-create a Default workspace
    with workspace_id=1, so a cache keyed only on workspace_id would let the
    second database serve stale results computed against the first database's
    folder set.

    Test shape (important):
      1. Create BOTH Database instances first. This means each DB's
         ``ensure_default_workspace`` has already run — so the
         ``create_workspace``'s ``invalidate_workspaces`` call (which, with a
         workspace_id-only key, would clobber the other DB's cache as a side
         effect of plain construction) fires *before* we prime anything.
      2. Then prime db_a's cache.
      3. Assert db_b cannot see db_a's entry.

    This ordering matters: if we created db_b *after* priming, a broken
    workspace_id-only cache would still masquerade as "isolated" because
    ``create_workspace`` wipes the entry. That would give a false positive
    for this sanity check.

    Removing the db_path dimension from the cache key makes the final
    ``db_b`` lookup assertion fail.
    """
    db_a = Database(str(tmp_path / "a.db"))
    db_b = Database(str(tmp_path / "b.db"))

    ws_a = db_a._active_workspace_id
    ws_b = db_b._active_workspace_id
    assert ws_a == ws_b, (
        "Test precondition: both fresh databases should reuse workspace_id=1; "
        f"got ws_a={ws_a} ws_b={ws_b}. If they ever differ this test still "
        "validates isolation — just for a different reason."
    )

    # db_a has one image in a linked folder -> new_count == 1.
    root_a = tmp_path / "shoot_a"
    _touch_image(str(root_a / "IMG.JPG"))
    workspace_folders.add_folder(db_a, str(root_a), name="shoot_a")

    # Prime db_a's cache AFTER both DBs exist. A cache keyed only on
    # workspace_id would now publish this entry under key=1 — visible to
    # any ``get(..., 1)``, including db_b's.
    result_a = get_new_images_for_workspace(db_a, ws_a)
    assert result_a["new_count"] == 1
    assert db_a._new_images_cache.get(db_a._db_path, ws_a) is not None

    # Cache lookup on db_b must NOT find db_a's entry. This is the assertion
    # that fails when the cache keys by workspace_id only.
    assert db_b._new_images_cache.get(db_b._db_path, ws_b) is None, (
        "db_b must not see db_a's cache entry — the shared NewImagesCache "
        "must key by (db_path, workspace_id), not workspace_id alone."
    )

    # Full round-trip: fetching via db_b must compute fresh against db_b's
    # (empty) folder set, not serve db_a's cached value.
    result_b = get_new_images_for_workspace(db_b, ws_b)
    assert result_b["new_count"] == 0, (
        f"db_b (empty folder set) must compute new_count=0, got "
        f"{result_b['new_count']} — stale data from db_a leaked across the "
        "shared cache."
    )


def test_count_new_images_skips_dotfiles(db_with_workspace):
    """Dotfiles (e.g. macOS AppleDouble ``._IMG_0001.JPG`` sidecars) must not be
    counted as new, since the scanner never ingests them."""
    db, ws_id, tmp_path = db_with_workspace
    root = tmp_path / "shoot"
    _touch_image(str(root / "IMG_0001.JPG"))
    # AppleDouble sidecar next to the real file. Use _touch_image so the
    # suffix matches SUPPORTED_EXTENSIONS; the filter must still reject it
    # because of the leading dot.
    _touch_image(str(root / "._IMG_0001.JPG"))
    workspace_folders.add_folder(db, str(root), name="shoot")

    from new_images import count_new_images_for_workspace
    result = count_new_images_for_workspace(db, ws_id)

    assert result["new_count"] == 1, (
        f"Expected 1 new image (dotfile skipped), got {result['new_count']}. "
        f"sample={result['sample']}"
    )
    assert all(not os.path.basename(s).startswith(".") for s in result["sample"])


def test_invalidate_new_images_after_scan_normalizes_trailing_slash(tmp_path):
    """Caller-supplied root with a trailing slash must still match folders stored
    by the scanner as ``str(Path(...))`` (no trailing slash)."""
    from services.scan_work import _invalidate_new_images_after_scan

    db = Database(str(tmp_path / "test.db"))
    ws_id = db.ensure_default_workspace()
    db.commit()
    db.set_active_workspace(ws_id)

    root = tmp_path / "shoot"
    _touch_image(str(root / "IMG_0001.JPG"))
    # Folder stored in canonical form (no trailing slash), matching what the
    # scanner writes via str(Path(...)).
    workspace_folders.add_folder(db, str(root), name="shoot")

    # Prime the cache.
    get_new_images_for_workspace(db, ws_id)
    assert db._new_images_cache.get(db._db_path, ws_id) is not None

    # Invalidate with a trailing slash. Must still clear the cache.
    _invalidate_new_images_after_scan(db, str(root) + "/")

    assert db._new_images_cache.get(db._db_path, ws_id) is None, (
        "Trailing-slash root must be normalized so path = ? matches the "
        "canonical form stored in the folders table"
    )


def test_invalidate_new_images_after_scan_follows_symlinked_root(tmp_path):
    """A scan reached through a symlink catalogs the folder under its
    resolved path (``file_identity.catalog_scan_root``); invalidating with
    the symlink spelling the user picked must still clear the cache."""
    from services.scan_work import _invalidate_new_images_after_scan

    db = Database(str(tmp_path / "test.db"))
    ws_id = db.ensure_default_workspace()
    db.commit()
    db.set_active_workspace(ws_id)

    root = tmp_path / "shoot"
    _touch_image(str(root / "IMG_0001.JPG"))
    workspace_folders.add_folder(db, str(root), name="shoot")
    link = tmp_path / "shoot-link"
    link.symlink_to(root, target_is_directory=True)

    get_new_images_for_workspace(db, ws_id)
    assert db._new_images_cache.get(db._db_path, ws_id) is not None

    _invalidate_new_images_after_scan(db, str(link))

    assert db._new_images_cache.get(db._db_path, ws_id) is None


def test_invalidate_new_images_after_scan_preserves_dotdot_segments(tmp_path):
    """Caller-supplied root with ``..`` segments must still match folders stored
    by the scanner as ``str(Path(...))`` — which preserves ``..`` segments.

    Using ``os.path.normpath`` here would resolve ``..`` to a non-matching
    canonical path, leaving the cache stale after a successful scan launched
    against a path like ``/data/shoot/../trip``."""
    from pathlib import Path

    from services.scan_work import _invalidate_new_images_after_scan

    db = Database(str(tmp_path / "test.db"))
    ws_id = db.ensure_default_workspace()
    db.commit()
    db.set_active_workspace(ws_id)

    # Build a path containing `..`. Mirror what the scanner would do: store
    # the folder via str(Path(...)) so the `..` segment survives in
    # folders.path.
    dotdot_path = tmp_path / "x" / ".." / "y"
    # Create the resolved directory on disk with a real image so
    # count_new_images_for_workspace can walk it (it needs os.path.isdir to
    # pass).
    (tmp_path / "y").mkdir()
    _touch_image(str(tmp_path / "y" / "IMG_0001.JPG"))

    stored = str(Path(dotdot_path))
    assert ".." in stored, (
        f"Test precondition: str(Path(...)) must preserve `..` — got {stored!r}. "
        "If your platform's pathlib collapses `..`, this test is moot."
    )
    workspace_folders.add_folder(db, stored, name="y")

    # Prime the cache.
    get_new_images_for_workspace(db, ws_id)
    assert db._new_images_cache.get(db._db_path, ws_id) is not None

    # Invalidate using the same `..`-bearing path. Canonicalization inside
    # the helper must use str(Path(...)) (which keeps `..`) rather than
    # os.path.normpath (which would resolve `..` and produce a mismatch).
    _invalidate_new_images_after_scan(db, stored)

    assert db._new_images_cache.get(db._db_path, ws_id) is None, (
        "Root containing `..` must match the canonical form stored by the "
        "scanner (which also preserves `..` via str(Path(...))). Using "
        "os.path.normpath here would resolve `..` and leave the cache stale."
    )


def test_invalidate_new_images_after_scan_clears_shared_cache_across_instances(tmp_path):
    """End-to-end coverage of _invalidate_new_images_after_scan:

    - Includes a descendant folder auto-registered with parent_id so the LIKE
      query must pick it up to invalidate the workspace that only references
      the descendant.
    - Uses two Database instances against the same DB file: populate via
      db_a, invalidate via db_b, assert db_a sees the cleared cache. This
      locks in the shared-cache contract.
    """
    from services.scan_work import _invalidate_new_images_after_scan

    # db_a populates the cache for a workspace whose only linked folder is a
    # descendant of `root`.
    db_a = Database(str(tmp_path / "test.db"))
    ws_id = db_a.ensure_default_workspace()
    db_a.commit()
    db_a.set_active_workspace(ws_id)

    root = tmp_path / "shoot"
    descendant = root / "day1"
    _touch_image(str(descendant / "IMG_0001.JPG"))

    root_id = workspace_folders.add_folder(db_a, str(root), name="shoot")
    descendant_id = workspace_folders.add_folder(
        db_a, str(descendant), name="day1", parent_id=root_id
    )

    # Create a second workspace that only links the descendant folder, so
    # invalidation via the LIKE query (on the root path) must reach it.
    ws_b = db_a.create_workspace("B")
    db_a.commit()
    workspace_folders.add_workspace_folder(db_a, ws_b, descendant_id)

    # Prime caches for both workspaces via db_a.
    get_new_images_for_workspace(db_a, ws_id)
    get_new_images_for_workspace(db_a, ws_b)
    assert db_a._new_images_cache.get(db_a._db_path, ws_id) is not None
    assert db_a._new_images_cache.get(db_a._db_path, ws_b) is not None

    # Invalidate from a DIFFERENT Database instance to exercise the shared
    # cache contract end-to-end.
    db_b = Database(str(tmp_path / "test.db"))
    _invalidate_new_images_after_scan(db_b, str(root))

    # db_a must observe the cleared caches for both workspaces, including the
    # one that only references the descendant folder (proves the LIKE picked
    # it up).
    assert db_a._new_images_cache.get(db_a._db_path, ws_id) is None, (
        "Cache for workspace linked to root should be cleared"
    )
    assert db_a._new_images_cache.get(db_a._db_path, ws_b) is None, (
        "Cache for workspace linked only to descendant folder should be cleared "
        "(LIKE query must match auto-registered subfolders)"
    )


class _CapturingConn:
    """Proxy that forwards every attr to the real sqlite3 connection but
    captures parameters of ``folders``/``LIKE`` queries for assertions.

    Needed because ``sqlite3.Connection.execute`` is a read-only built-in
    attribute and cannot be monkeypatched directly.
    """

    def __init__(self, real_conn, captured):
        self._real = real_conn
        self._captured = captured

    def execute(self, sql, params=()):
        if "folders" in sql and "LIKE" in sql:
            self._captured["params"] = params
        return self._real.execute(sql, params)

    def __getattr__(self, name):
        return getattr(self._real, name)


def test_invalidate_new_images_after_scan_uses_os_sep(db_with_workspace):
    """The descendant LIKE pattern must end in ``os.sep + '%'`` so it matches
    folder paths stored by the scanner via ``str(Path(...))`` — which uses
    ``\\`` on Windows and ``/`` on POSIX."""
    from services.scan_work import _invalidate_new_images_after_scan

    db, ws_id, tmp_path = db_with_workspace
    captured = {}
    db.conn = _CapturingConn(db.conn, captured)

    _invalidate_new_images_after_scan(db, str(tmp_path / "root"))

    assert "params" in captured, "Expected LIKE query on folders to fire"
    assert captured["params"][1].endswith(os.sep + "%"), (
        f"Descendant LIKE pattern must end with os.sep + %, "
        f"got {captured['params'][1]!r}"
    )


def test_invalidate_new_images_after_scan_windows_separator(db_with_workspace, monkeypatch):
    """Simulate Windows: the scanner stores folder paths with backslashes via
    ``str(Path(...))``, so the LIKE descendant pattern must also use
    backslashes. Verified here by monkeypatching ``os.sep`` to ``\\``."""
    import app as app_module
    from services.scan_work import _invalidate_new_images_after_scan

    db, ws_id, tmp_path = db_with_workspace
    captured = {}
    db.conn = _CapturingConn(db.conn, captured)

    # Patch os.sep on the ``os`` module the helper resolves through so it sees
    # the Windows separator during this call.
    monkeypatch.setattr(app_module.os, "sep", "\\")
    # os.path.normpath on POSIX won't rewrite ``C:\shoot``; pass a path that
    # normpath leaves alone so we can assert on the trailing separator.
    _invalidate_new_images_after_scan(db, "C:\\shoot")

    assert "params" in captured, "Expected LIKE query on folders to fire"
    assert captured["params"][1].endswith("\\%"), (
        f"Windows pattern must end with \\%, got {captured['params'][1]!r}"
    )


def test_get_new_images_for_workspace_race_does_not_repopulate_stale(db_with_workspace, monkeypatch):
    """If invalidation fires during compute, the stale result must not be cached."""
    db, ws_id, tmp_path = db_with_workspace
    root = tmp_path / "shoot"
    _touch_image(str(root / "IMG.JPG"))
    root_id = workspace_folders.add_folder(db, str(root), name="shoot")

    import new_images

    def racing_compute(db_arg, ws_id_arg, **kwargs):
        # Simulate an invalidation that fires while we're "walking."
        db_arg.invalidate_new_images_cache_for_folders([root_id])
        return {"new_count": 999, "per_root": [], "sample": []}  # stale value

    monkeypatch.setattr(new_images, "count_new_images_for_workspace", racing_compute)

    get_new_images_for_workspace(db, ws_id)
    # Cache must NOT hold the stale value.
    assert db._new_images_cache.get(db._db_path, ws_id) is None, "Stale compute leaked into cache"


def test_scan_handler_invalidates_cache_when_scan_raises(tmp_path, monkeypatch):
    """If do_scan raises partway through, invalidation must still run because
    scanner.scan commits photo rows incrementally. The try/finally in the scan
    handlers at vireo/app.py guarantees this."""
    from services import scan_work

    db = Database(str(tmp_path / "test.db"))
    ws_id = db.ensure_default_workspace()
    db.commit()
    db.set_active_workspace(ws_id)
    root = tmp_path / "shoot"
    _touch_image(str(root / "IMG.JPG"))
    root_id = workspace_folders.add_folder(db, str(root), name="shoot")

    # Prime the cache.
    get_new_images_for_workspace(db, ws_id)
    assert db._new_images_cache.get(db._db_path, ws_id) is not None

    # Simulate the try/finally pattern used in api_job_scan / api_job_import_full:
    # do_scan raises, invalidation still runs in finally.
    try:
        try:
            raise RuntimeError("simulated mid-scan failure")
        finally:
            scan_work._invalidate_new_images_after_scan(db, str(root))
    except RuntimeError:
        pass

    assert db._new_images_cache.get(db._db_path, ws_id) is None, (
        "Cache must be invalidated even when the scan raises"
    )


def test_pipeline_job_scan_invalidates_cache(tmp_path, monkeypatch):
    """The pipeline_job scanner stage (the third scan path alongside
    api_job_scan and api_job_import_full) must invalidate the new-images
    cache. Prior to this fix, a pipeline run from templates/pipeline.html
    would scan photos without clearing the banner's "N new images" count,
    so the banner stayed stale until TTL.

    Runs the full pipeline job with classify / extract-masks / regroup
    skipped so the test completes quickly; asserts the cache for the active
    workspace was cleared by the time the job returns.
    """
    import config as cfg
    from PIL import Image
    from pipeline_job import PipelineParams, run_pipeline_job

    monkeypatch.setenv("HOME", str(tmp_path))
    cfg.CONFIG_PATH = str(tmp_path / "config.json")

    photo_dir = tmp_path / "photos"
    photo_dir.mkdir()
    Image.new("RGB", (100, 100), "red").save(str(photo_dir / "a.jpg"))
    Image.new("RGB", (100, 100), "red").save(str(photo_dir / "b.jpg"))

    db_path = str(tmp_path / "test.db")
    db = Database(db_path)
    ws_id = db._active_workspace_id

    # Register the source folder against the workspace so
    # count_new_images_for_workspace has something to enumerate.
    workspace_folders.add_folder(db, str(photo_dir), name="photos")

    # Prime the cache: two files present, none ingested yet -> new_count=2.
    primed = get_new_images_for_workspace(db, ws_id)
    assert primed["new_count"] == 2
    assert db._new_images_cache.get(db._db_path, ws_id) is not None

    # Minimal FakeRunner inline so we don't couple this test to
    # tests/test_pipeline_job.py's helper class.
    class _Runner:
        def push_event(self, *a, **k): pass
        def set_steps(self, *a, **k): pass
        def update_step(self, *a, **k): pass
        def is_cancelled(self, *a, **k): return False

    job = {
        "id": "test-pipeline-invalidates",
        "type": "pipeline",
        "status": "running",
        "started_at": "2026-01-01T00:00:00",
        "finished_at": None,
        "progress": {"current": 0, "total": 0, "current_file": ""},
        "result": None,
        "errors": [],
        "config": {},
        "workspace_id": ws_id,
    }

    params = PipelineParams(
        source=str(photo_dir),
        skip_classify=True,
        skip_extract_masks=True,
        skip_regroup=True,
    )

    run_pipeline_job(job, _Runner(), db_path, ws_id, params)

    # After the scan, the cache must be cleared so the next banner fetch
    # recomputes against the updated photos table.
    assert db._new_images_cache.get(db._db_path, ws_id) is None, (
        "pipeline_job scanner_stage must invalidate the new-images cache "
        "for roots fed to do_scan (try/finally mirrors api_job_scan)"
    )
    # Sanity-check that the helper the scan job calls still resolves to the
    # same canonical implementation used by pipeline_job.
    import new_images as new_images_mod
    from services import scan_work
    assert scan_work._invalidate_new_images_after_scan is (
        new_images_mod.invalidate_new_images_after_scan
    )


def test_audit_import_untracked_invalidates_cache(db_with_workspace):
    """audit.import_untracked() calls scanner.scan internally (once per unique
    parent directory of the untracked paths). Each scan must invalidate the
    new-images cache for workspaces that reference the scanned folder so the
    banner updates immediately rather than waiting for TTL expiry.

    Mirrors the try/finally pattern in pipeline_job.scanner_stage and the
    api_job_scan / api_job_import_full handlers.
    """
    from audit import import_untracked

    db, ws_id, tmp_path = db_with_workspace
    root = tmp_path / "shoot"
    img_path = root / "IMG_0001.JPG"
    _touch_image(str(img_path))
    workspace_folders.add_folder(db, str(root), name="shoot")

    # Prime the cache: one file present, none ingested -> new_count=1.
    primed = get_new_images_for_workspace(db, ws_id)
    assert primed["new_count"] == 1
    assert db._new_images_cache.get(db._db_path, ws_id) is not None

    import_untracked(db, [str(img_path)])

    assert db._new_images_cache.get(db._db_path, ws_id) is None, (
        "audit.import_untracked must invalidate the new-images cache for "
        "every scanned parent directory (try/finally mirrors pipeline_job)"
    )


def test_invalidate_new_images_cache_for_folders_handles_thousands_of_ids(
    db_with_workspace,
):
    """A scan of a deep tree can auto-register thousands of descendant folders.
    Passing them all to ``invalidate_new_images_cache_for_folders`` must not
    raise ``OperationalError: too many SQL variables``.

    The helper should chunk the ``IN (?, ?, ...)`` query rather than building a
    single placeholder list whose length exceeds SQLite's
    ``SQLITE_LIMIT_VARIABLE_NUMBER``. To make this test fast and independent
    of the host SQLite build (the default cap varies — 999 on old builds,
    250000 on newer ones), we lower the cap on the connection via
    ``setlimit`` so a modest list is enough to expose the bug.
    """
    import sqlite3
    db, ws_id, tmp_path = db_with_workspace

    # Lower the variable cap so 2500 ids would blow past it if the helper
    # did not chunk.
    db.conn.setlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, 500)

    # 2500 unknown folder_ids: SQL simply returns no rows, but must execute
    # without raising.
    unknown_ids = list(range(100000, 102500))
    db.invalidate_new_images_cache_for_folders(unknown_ids)  # must not raise

    # Now build a scenario with a real linked folder mixed in with many unknown
    # ids. Prime the cache, invalidate, and assert it was cleared.
    root = tmp_path / "shoot"
    _touch_image(str(root / "IMG.JPG"))
    root_id = workspace_folders.add_folder(db, str(root), name="shoot")

    get_new_images_for_workspace(db, ws_id)
    assert db._new_images_cache.get(db._db_path, ws_id) is not None

    mixed = unknown_ids + [root_id]
    db.invalidate_new_images_cache_for_folders(mixed)
    assert db._new_images_cache.get(db._db_path, ws_id) is None, (
        "Chunked invalidation must still clear the real linked folder's workspace"
    )


def test_delete_workspace_clears_cache(tmp_path):
    """Deleting a workspace must drop its cached new-images entry immediately.
    Otherwise, if SQLite later reuses the rowid for a new workspace, stale
    data leaks across identities until TTL expiry."""
    db = Database(str(tmp_path / "test.db"))
    ws_id = db.ensure_default_workspace()
    db.commit()
    db.set_active_workspace(ws_id)
    ws_tmp = db.create_workspace("to-delete")
    db.commit()

    # Populate the cache directly (avoids needing a real folder / photo setup).
    db._new_images_cache.set(
        db._db_path, ws_tmp, {"new_count": 7, "per_root": [], "sample": []}
    )
    assert db._new_images_cache.get(db._db_path, ws_tmp) is not None

    workspace_lifecycle.delete_workspace(db, ws_tmp)

    assert db._new_images_cache.get(db._db_path, ws_tmp) is None, (
        "delete_workspace must invalidate the new-images cache entry"
    )


def test_create_workspace_clears_stale_cache_on_id_reuse(tmp_path):
    """SQLite's ``INTEGER PRIMARY KEY`` (without AUTOINCREMENT) can reuse a
    deleted rowid. If a cache entry exists under a rowid at the moment a new
    workspace is created with that id, the new workspace must NOT inherit it.

    We simulate this by seeding the cache *after* the delete (to mimic a race
    where an in-flight compute from a prior request wrote a stale entry after
    the delete's invalidation), then creating a new workspace and asserting
    its ``create_workspace`` hook cleared the stale entry.
    """
    db = Database(str(tmp_path / "test.db"))
    ws_default = db.ensure_default_workspace()
    db.commit()
    db.set_active_workspace(ws_default)

    ws_a = db.create_workspace("A")
    db.commit()
    stale_payload = {"new_count": 42, "per_root": [], "sample": ["/stale.JPG"]}

    workspace_lifecycle.delete_workspace(db, ws_a)

    # Simulate a late write landing in the cache AFTER delete_workspace's
    # invalidation ran. In production this could happen if an in-flight
    # ``get_new_images_for_workspace`` for ws_a computed a result and called
    # ``set`` with a stale generation that happened to match (or if the cache
    # was repopulated by a reader racing with delete). Passing ``generation``
    # unconditionally here seeds the entry regardless of the generation
    # invalidate_workspaces bumped.
    db._new_images_cache.set(db._db_path, ws_a, stale_payload)
    assert db._new_images_cache.get(db._db_path, ws_a) == stale_payload

    # Create a new workspace. SQLite typically reuses the highest freed rowid,
    # so this usually gets ws_a's old id.
    ws_b = db.create_workspace("B")
    db.commit()

    if ws_a == ws_b:
        # Id was reused — create_workspace's hook must have cleared the stale
        # entry so the new workspace does NOT inherit the old payload.
        assert db._new_images_cache.get(db._db_path, ws_b) is None, (
            f"create_workspace must clear any stale cache entry for the reused "
            f"id={ws_b}; found {db._new_images_cache.get(db._db_path, ws_b)!r}"
        )
    else:  # pragma: no cover — sqlite3 almost always reuses the highest freed rowid
        # No id reuse; verify the new workspace has no stale cache entry under
        # its own id (trivially true) and that the original stale entry is
        # untouched (since it's under a different id now).
        assert db._new_images_cache.get(db._db_path, ws_b) is None

    # And a full round-trip: fetching new-images for ws_b must not return the
    # stale payload from ws_a.
    result = get_new_images_for_workspace(db, ws_b)
    assert result != stale_payload, (
        f"New workspace (id={ws_b}) must not inherit deleted workspace's cache "
        f"(id reuse of {ws_a}? {ws_a == ws_b})"
    )


def test_delete_photos_invalidates_cache(db_with_workspace):
    """Deleting photos must invalidate the new-images cache.

    In "Remove from Vireo" mode the on-disk files stay put; the photo rows
    go away. Those files immediately become eligible for new-image detection
    again. Without an invalidation, ``/api/workspaces/active/new-images``
    keeps serving the cached pre-delete ``new_count`` for up to the TTL.
    """
    db, ws_id, tmp_path = db_with_workspace
    root = tmp_path / "shoot"
    _touch_image(str(root / "a.JPG"))
    _touch_image(str(root / "b.JPG"))
    root_id = workspace_folders.add_folder(db, str(root), name="shoot")

    # Ingest both so they're not "new".
    a_id = photo_ingest.add_photo(
        db, folder_id=root_id, filename="a.JPG", extension=".JPG",
        file_size=1, file_mtime=0.0,
    )
    photo_ingest.add_photo(
        db, folder_id=root_id, filename="b.JPG", extension=".JPG",
        file_size=1, file_mtime=0.0,
    )

    # Prime the cache: nothing should be new yet.
    r1 = get_new_images_for_workspace(db, ws_id)
    assert r1["new_count"] == 0
    assert db._new_images_cache.get(db._db_path, ws_id) is not None

    # Remove a.JPG's photo row but leave the file on disk (mimics
    # "Remove from Vireo" semantics — delete_photos does not touch files).
    catalog_deletion.delete_photos(db, [a_id])

    # a.JPG on disk is now untracked: it should re-appear as "new" on the
    # next read. If the cache was not invalidated, this would still be 0.
    r2 = get_new_images_for_workspace(db, ws_id)
    assert r2["new_count"] == 1, (
        f"Expected a.JPG to re-surface as new after delete_photos removed "
        f"its row; got new_count={r2['new_count']}. per_root={r2['per_root']}"
    )


def test_add_workspace_folder_invalidates_cache(tmp_path):
    """Linking a folder to a workspace must clear the workspace's cached
    new-images payload. Otherwise the banner keeps showing the pre-link
    ``new_count`` (e.g. ``0``) until TTL expiry even though the newly-linked
    folder's untracked files are now in scope.
    """
    db = Database(str(tmp_path / "test.db"))
    ws_a = db.ensure_default_workspace()
    ws_b = db.create_workspace("B")
    db.commit()

    # Add a folder under workspace B only. ``add_folder`` auto-links to the
    # active workspace, so set ws_b active first.
    db.set_active_workspace(ws_b)
    root = tmp_path / "unattached"
    _touch_image(str(root / "IMG.JPG"))
    folder_id = workspace_folders.add_folder(db, str(root), name="unattached")

    # Prime the cache for ws_a — it has no linked folders yet, so new_count=0.
    db.set_active_workspace(ws_a)
    r1 = get_new_images_for_workspace(db, ws_a)
    assert r1["new_count"] == 0
    assert db._new_images_cache.get(db._db_path, ws_a) is not None

    # Link the folder to ws_a. This must invalidate ws_a's cache so the
    # banner reflects the newly-visible untracked file.
    workspace_folders.add_workspace_folder(db, ws_a, folder_id)

    assert db._new_images_cache.get(db._db_path, ws_a) is None, (
        "add_workspace_folder must invalidate the workspace's new-images cache"
    )


def test_remove_workspace_folder_invalidates_cache(db_with_workspace):
    """Unlinking a folder from a workspace must clear the cached new-images
    payload so the banner stops crediting the removed folder's untracked
    files to this workspace.
    """
    db, ws_id, tmp_path = db_with_workspace
    root = tmp_path / "shoot"
    _touch_image(str(root / "IMG.JPG"))
    folder_id = workspace_folders.add_folder(db, str(root), name="shoot")

    # Prime the cache: one untracked file in this workspace.
    r1 = get_new_images_for_workspace(db, ws_id)
    assert r1["new_count"] == 1
    assert db._new_images_cache.get(db._db_path, ws_id) is not None

    workspace_folders.remove_workspace_folder(db, ws_id, folder_id)

    assert db._new_images_cache.get(db._db_path, ws_id) is None, (
        "remove_workspace_folder must invalidate the workspace's "
        "new-images cache"
    )


def test_move_folders_to_workspace_invalidates_both_workspaces(tmp_path):
    """``move_folders_to_workspace`` changes folder membership for BOTH the
    source and target workspaces, so each workspace's cached new-images
    payload must be dropped.
    """
    db = Database(str(tmp_path / "test.db"))
    ws_a = db.ensure_default_workspace()
    ws_b = db.create_workspace("B")
    db.commit()

    # Add a folder to ws_a (auto-linked via add_folder).
    db.set_active_workspace(ws_a)
    root = tmp_path / "shoot"
    _touch_image(str(root / "IMG.JPG"))
    folder_id = workspace_folders.add_folder(db, str(root), name="shoot")

    # Prime both caches.
    get_new_images_for_workspace(db, ws_a)
    get_new_images_for_workspace(db, ws_b)
    assert db._new_images_cache.get(db._db_path, ws_a) is not None
    assert db._new_images_cache.get(db._db_path, ws_b) is not None

    # Move folder from ws_a to ws_b.
    result = workspace_folders.move_folders_to_workspace(db, ws_a, ws_b, [folder_id])
    assert result["folders_moved"] == 1

    assert db._new_images_cache.get(db._db_path, ws_a) is None, (
        "move_folders_to_workspace must invalidate the source workspace's cache"
    )
    assert db._new_images_cache.get(db._db_path, ws_b) is None, (
        "move_folders_to_workspace must invalidate the target workspace's cache"
    )


# ---------------------------------------------------------------------------
# Offline volumes: reported, never raised
# ---------------------------------------------------------------------------

class _FakeReachability:
    """Scripted stand-in for ``volume_reachability.VolumeReachability``."""

    def __init__(self, offline_prefixes=(), mount_root="/Volumes/Fake"):
        self.offline_prefixes = tuple(offline_prefixes)
        self.mount_root = mount_root
        self.checked = []
        self.marked_offline = []

    def check(self, path):
        self.checked.append(path)
        for prefix in self.offline_prefixes:
            if path.startswith(prefix):
                return self.mount_root, False
        return self.mount_root, True

    def mark_offline(self, root):
        self.marked_offline.append(root)


def test_count_seeds_and_records_durable_mount_history(db_with_workspace, monkeypatch):
    """New-images probes consume and extend the catalog's mount evidence."""
    import volume_reachability
    from new_images import count_new_images_for_workspace

    db, ws_id, tmp_path = db_with_workspace
    root = tmp_path / "photos"
    _touch_image(str(root / "a.jpg"))
    workspace_folders.add_folder(db, str(root), name="photos")
    seeded = []
    recorded = []

    monkeypatch.setattr(
        volume_reachability, "load_known_mount_roots",
        lambda checked_db: {"/mnt/old"} if checked_db is db else set(),
    )
    monkeypatch.setattr(
        volume_reachability, "seed_known_mount_roots",
        lambda roots: seeded.append(set(roots)),
    )
    monkeypatch.setattr(
        volume_reachability, "was_observed_mounted", lambda root: True,
    )
    monkeypatch.setattr(
        volume_reachability, "record_known_mount_roots",
        lambda checked_db, baseline: recorded.append((checked_db, baseline)),
    )
    gate = _FakeReachability(mount_root="/mnt/NAS")

    result = count_new_images_for_workspace(
        db, ws_id, reachability=gate,
    )

    assert result["new_count"] == 1
    assert seeded == [{"/mnt/old"}]
    assert recorded == [(db, {"/mnt/NAS": True})]


def test_count_skips_root_on_offline_volume_and_reports_it(db_with_workspace):
    """A root whose volume the gate reports offline is skipped without any
    filesystem walk and named in the result, while other roots still count."""
    from new_images import count_new_images_for_workspace

    db, ws_id, tmp_path = db_with_workspace
    online = tmp_path / "online"
    offline = tmp_path / "offline"
    _touch_image(str(online / "a.jpg"))
    _touch_image(str(offline / "b.jpg"))
    workspace_folders.add_folder(db, str(online), name="online")
    workspace_folders.add_folder(db, str(offline), name="offline")

    gate = _FakeReachability(offline_prefixes=(str(offline),))
    result = count_new_images_for_workspace(db, ws_id, reachability=gate)

    assert result["new_count"] == 1
    assert result["unreachable_roots"] == [str(offline)]
    by_path = {r["path"]: r for r in result["per_root"]}
    assert by_path[str(offline)]["unreachable"] is True
    assert by_path[str(offline)]["new_count"] == 0
    assert "unreachable" not in by_path[str(online)]
    assert str(offline) in gate.checked


def test_count_marks_root_offline_when_walk_raises_enotconn(
    db_with_workspace, monkeypatch,
):
    """``ENOTCONN`` mid-walk (macOS SMB share dropping) abandons that root,
    publishes the outage to the gate, and does not raise — the exact
    failure that used to kill the walk with a traceback."""
    import errno

    import new_images as new_images_module
    from new_images import count_new_images_for_workspace

    db, ws_id, tmp_path = db_with_workspace
    healthy = tmp_path / "healthy"
    flaky = tmp_path / "flaky"
    _touch_image(str(healthy / "ok.jpg"))
    _touch_image(str(flaky / "first.jpg"))
    _touch_image(str(flaky / "second.jpg"))
    workspace_folders.add_folder(db, str(healthy), name="healthy")
    workspace_folders.add_folder(db, str(flaky), name="flaky")

    real_walk = new_images_module.safe_scan_walk

    def walk_that_drops(top, onerror=None, **kwargs):
        if top == str(flaky):
            # One file is yielded (and would have been counted) before the
            # share disappears under the walk.
            yield top, [], ["first.jpg"]
            onerror(OSError(errno.ENOTCONN, "Socket is not connected", top))
            yield top, [], ["second.jpg"]
            return
        yield from real_walk(top, onerror=onerror, **kwargs)

    monkeypatch.setattr(new_images_module, "safe_scan_walk", walk_that_drops)

    gate = _FakeReachability()
    result = count_new_images_for_workspace(db, ws_id, reachability=gate)

    assert result["new_count"] == 1, "the abandoned root's partial count is dropped"
    assert result["sample"] == [str(healthy / "ok.jpg")]
    assert result["unreachable_roots"] == [str(flaky)]
    assert gate.marked_offline == [gate.mount_root]
    by_path = {r["path"]: r for r in result["per_root"]}
    assert by_path[str(flaky)]["unreachable"] is True


def test_count_keeps_walking_past_permission_errors(db_with_workspace, monkeypatch):
    """Per-folder errors that are not volume loss (EACCES) are skipped the
    way the scanner skips them; the root is neither abandoned nor flagged."""
    import errno

    import new_images as new_images_module
    from new_images import count_new_images_for_workspace

    db, ws_id, tmp_path = db_with_workspace
    root = tmp_path / "root"
    _touch_image(str(root / "a.jpg"))
    _touch_image(str(root / "b.jpg"))
    workspace_folders.add_folder(db, str(root), name="root")

    def walk_with_denied_subdir(top, onerror=None, **kwargs):
        yield top, ["denied"], ["a.jpg"]
        onerror(OSError(errno.EACCES, "Permission denied", os.path.join(top, "denied")))
        yield top, [], ["b.jpg"]

    monkeypatch.setattr(new_images_module, "safe_scan_walk", walk_with_denied_subdir)

    gate = _FakeReachability()
    result = count_new_images_for_workspace(db, ws_id, reachability=gate)

    assert result["new_count"] == 2
    assert result["unreachable_roots"] == []
    assert result["incomplete_roots"] == [str(root)]
    assert gate.marked_offline == []


def test_count_uses_shared_gate_by_default(db_with_workspace, monkeypatch):
    import volume_reachability
    from new_images import count_new_images_for_workspace

    db, ws_id, tmp_path = db_with_workspace
    root = tmp_path / "root"
    _touch_image(str(root / "a.jpg"))
    workspace_folders.add_folder(db, str(root), name="root")

    gate = _FakeReachability(offline_prefixes=(str(root),))
    monkeypatch.setattr(volume_reachability, "get_shared", lambda: gate)

    result = count_new_images_for_workspace(db, ws_id)
    assert result["unreachable_roots"] == [str(root)]
    assert result["new_count"] == 0


def test_count_probes_reachability_before_any_root_filesystem_check(
    db_with_workspace, monkeypatch,
):
    """For a root the gate reports offline, neither the bundle-exclusion check
    (which lstat's path components) nor ``isdir`` may run: on a dead mount
    those are unbounded lookups and must stay behind the bounded probe."""
    import new_images as new_images_module
    from new_images import count_new_images_for_workspace

    db, ws_id, tmp_path = db_with_workspace
    offline = tmp_path / "offline"
    _touch_image(str(offline / "a.jpg"))
    workspace_folders.add_folder(db, str(offline), name="offline")

    touched = []
    monkeypatch.setattr(
        new_images_module, "is_excluded_scan_path",
        lambda p: touched.append(("excluded", p)) or False,
    )
    monkeypatch.setattr(
        new_images_module.os.path, "isdir",
        lambda p: touched.append(("isdir", p)) or True,
    )
    gate = _FakeReachability(offline_prefixes=(str(offline),))
    result = count_new_images_for_workspace(db, ws_id, reachability=gate)

    assert result["unreachable_roots"] == [str(offline)]
    assert touched == [], f"filesystem checks ran on an offline root: {touched}"
    assert gate.checked == [str(offline)]


def test_count_does_no_unbounded_lookups_on_reachable_mount_shaped_root(
    db_with_workspace, monkeypatch,
):
    """After the gate says a mount-shaped root is reachable, nothing may run
    an unbounded lookup on it before the walk: no ``is_excluded_scan_path``
    (component lstat's), no ``isdir``. The walk itself is the first touch."""
    import new_images as new_images_module
    from new_images import count_new_images_for_workspace

    db, ws_id, tmp_path = db_with_workspace
    root = tmp_path / "nas"
    _touch_image(str(root / "a.jpg"))
    workspace_folders.add_folder(db, str(root), name="nas")

    touched = []
    monkeypatch.setattr(
        new_images_module, "is_excluded_scan_path",
        lambda p: touched.append(("excluded", p)) or False,
    )
    monkeypatch.setattr(
        new_images_module.os.path, "isdir",
        lambda p: touched.append(("isdir", p)) or True,
    )
    gate = _FakeReachability(mount_root="/Volumes/Fake")  # everything reachable, mount-shaped
    result = count_new_images_for_workspace(db, ws_id, reachability=gate)
    assert result["new_count"] == 1
    assert touched == [], f"unbounded lookups ran on a mount-shaped root: {touched}"


def test_count_excludes_bundle_root_on_mount_lexically(db_with_workspace, monkeypatch):
    """A Photos library registered as a root on a share is still excluded, by
    name alone — no filesystem access."""
    import new_images as new_images_module
    from new_images import count_new_images_for_workspace

    db, ws_id, tmp_path = db_with_workspace
    bundle = tmp_path / "Photos Library.photoslibrary"
    _touch_image(str(bundle / "originals" / "a.jpg"))
    workspace_folders.add_folder(db, str(bundle), name="lib")
    monkeypatch.setattr(
        new_images_module, "safe_scan_walk",
        lambda *a, **k: pytest.fail("bundle root must not be walked"),
    )
    gate = _FakeReachability(mount_root="/Volumes/Fake")
    result = count_new_images_for_workspace(db, ws_id, reachability=gate)
    assert result["new_count"] == 0
    assert result["unreachable_roots"] == []


def test_count_excludes_alias_into_bundle_on_mount(db_with_workspace, monkeypatch):
    """``~/PhotoLib -> /Volumes/NAS/Photos Library.photoslibrary``: the literal
    root has no excluded component, but its lexically resolved form does, so
    the bundle is still excluded without touching the share."""
    import sys

    import new_images as new_images_module
    from new_images import count_new_images_for_workspace

    if sys.platform == "win32":
        pytest.skip("POSIX symlinks")
    db, ws_id, tmp_path = db_with_workspace
    alias = tmp_path / "PhotoLib"
    alias.symlink_to("/Volumes/Fake/Photos Library.photoslibrary")
    workspace_folders.add_folder(db, str(alias), name="lib")
    monkeypatch.setattr(
        new_images_module, "safe_scan_walk",
        lambda *a, **k: pytest.fail("bundle alias must not be walked"),
    )
    gate = _FakeReachability(mount_root="/Volumes/Fake")
    result = count_new_images_for_workspace(db, ws_id, reachability=gate)
    assert result["new_count"] == 0
    assert result["per_root"][0]["new_count"] == 0


def test_count_abandons_stalled_walk_and_reports_root_offline(db_with_workspace, monkeypatch):
    """A share that *blocks* in scandir (never raises) must not leave the
    compute pending forever: after ``stall_timeout`` without progress the root
    is reported offline, the gate is told, and the call returns."""
    import threading
    import time

    import new_images as new_images_module
    from new_images import count_new_images_for_workspace

    db, ws_id, tmp_path = db_with_workspace
    healthy = tmp_path / "healthy"
    wedged = tmp_path / "wedged"
    _touch_image(str(healthy / "ok.jpg"))
    _touch_image(str(wedged / "a.jpg"))
    workspace_folders.add_folder(db, str(healthy), name="healthy")
    workspace_folders.add_folder(db, str(wedged), name="wedged")

    release = threading.Event()
    real_walk = new_images_module.safe_scan_walk

    def walk_that_hangs(top, onerror=None, **kwargs):
        if top == str(wedged):
            yield top, [], ["a.jpg"]
            release.wait(synchronization_timeout(10))  # simulates an uninterruptible SMB stall
            yield top, [], []
            return
        yield from real_walk(top, onerror=onerror, **kwargs)

    monkeypatch.setattr(new_images_module, "safe_scan_walk", walk_that_hangs)
    monkeypatch.setattr(new_images_module, "_STALLED_WALKS", {})
    monkeypatch.setattr(new_images_module, "_STALLED_WALK_PATHS", set())
    gate = _FakeReachability()
    try:
        t0 = time.monotonic()
        result = count_new_images_for_workspace(
            db, ws_id, reachability=gate, stall_timeout=0.3,
        )
        elapsed = time.monotonic() - t0
        assert elapsed < 5, f"stalled walk held the compute for {elapsed:.1f}s"
        assert result["new_count"] == 1, "partial count from the wedged root is dropped"
        assert result["unreachable_roots"] == [str(wedged)]
        assert gate.marked_offline == [gate.mount_root]
        assert str(wedged) in new_images_module._STALLED_WALKS

        # While the wedged thread is still alive, a second check reports the
        # root offline at once instead of starting another walk into it.
        gate2 = _FakeReachability()
        again = count_new_images_for_workspace(
            db, ws_id, reachability=gate2, stall_timeout=0.3,
        )
        assert again["unreachable_roots"] == [str(wedged)]
        assert gate2.marked_offline == [gate2.mount_root]
    finally:
        release.set()
    new_images_module._STALLED_WALKS[str(wedged)].join(2)


def test_discovery_rechecks_transfer_priority_after_an_empty_final_root(db_with_workspace, monkeypatch):
    import new_images as module

    db, ws_id, tmp_path = db_with_workspace
    root = tmp_path / "empty"
    root.mkdir()
    workspace_folders.add_folder(db, str(root))
    transfer_started = [False]
    original = module._count_root_new_images

    def finish_root(*args, **kwargs):
        result = original(*args, **kwargs)
        transfer_started[0] = True  # No entry callback remains to observe it.
        return result

    monkeypatch.setattr(module, "_count_root_new_images", finish_root)
    with pytest.raises(module.DiscoveryDeferred):
        module.count_new_images_for_workspace(db, ws_id, should_yield=lambda: transfer_started[0])


def test_transfer_wait_is_not_mistaken_for_an_offline_root(tmp_path, monkeypatch):
    import threading

    import new_images as module

    root = tmp_path / "photos"
    _touch_image(str(root / "bird.jpg"))
    entered, release, finished = threading.Event(), threading.Event(), threading.Event()
    results = []
    gate = _FakeReachability()
    monkeypatch.setattr(module, "_WALK_POLL_SECONDS", 0.01)

    def checkpoint():
        entered.set()
        assert release.wait(synchronization_timeout(5))

    def run():
        try:
            results.append(module._walk_root_bounded(
                module._RootWalk(str(root), gate.mount_root, gate), set(), set(),
                module._WalkProgress(None, 1, 0, 0, 0, checkpoint), 0.03,
            ))
        finally:
            finished.set()

    thread = threading.Thread(target=run)
    thread.start()
    try:
        assert entered.wait(synchronization_timeout(5))
        # An intentional parked interval longer than the watchdog window
        # must neither abandon the root nor publish an offline verdict.
        assert not finished.wait(0.15)
        assert gate.marked_offline == []
    finally:
        release.set()
        thread.join(synchronization_timeout(5))
    assert not thread.is_alive()
    assert results[0][0] == [str(root / "bird.jpg")]
    assert gate.marked_offline == []


def test_count_caps_stalled_walks_globally(db_with_workspace, monkeypatch):
    """Distinct wedged roots cannot accumulate workers past the global cap.

    Slots are reserved before workers start, so the bound also holds when
    several walks are active at once and all later become uninterruptible.
    Once full, another root fails closed without spawning a thread.
    """
    import threading

    import new_images as new_images_module
    from new_images import count_new_images_for_workspace

    db, ws_id, tmp_path = db_with_workspace
    roots = [tmp_path / name for name in ("wedged-a", "wedged-b", "wedged-c")]
    for root in roots:
        _touch_image(str(root / "a.jpg"))
        workspace_folders.add_folder(db, str(root), name=root.name)

    release = threading.Event()
    started = []

    def walk_that_hangs(top, **_kwargs):
        started.append(top)
        yield top, [], ["a.jpg"]
        release.wait(synchronization_timeout(10))
        yield top, [], []

    monkeypatch.setattr(new_images_module, "safe_scan_walk", walk_that_hangs)
    monkeypatch.setattr(new_images_module, "_STALLED_WALKS", {})
    monkeypatch.setattr(new_images_module, "_STALLED_WALK_PATHS", set())
    monkeypatch.setattr(new_images_module, "_MAX_STALLED_WALKS", 2)
    workers = []
    try:
        result = count_new_images_for_workspace(
            db, ws_id, reachability=_FakeReachability(), stall_timeout=0.05,
        )
        assert result["unreachable_roots"] == [str(root) for root in roots]
        assert started == [str(root) for root in roots[:2]], (
            "the saturated third root must not spawn a worker"
        )
        assert set(new_images_module._STALLED_WALKS) == {
            str(root) for root in roots[:2]
        }
        workers = list(new_images_module._STALLED_WALKS.values())
    finally:
        release.set()
    for worker in workers:
        worker.join(2)


def test_overlapping_healthy_walk_waits_without_marking_offline(tmp_path, monkeypatch):
    """A second workspace sharing a root coordinates with its active walk.

    Per-workspace caches can legitimately overlap. The second caller waits
    and retries after the first healthy worker instead of treating ordinary
    concurrency as proof that the process-wide volume is offline.
    """
    import threading
    import time

    import new_images as new_images_module

    root_path = str(tmp_path / "shared")
    photo_path = str(tmp_path / "shared" / "a.jpg")
    _touch_image(photo_path)
    first_paused = threading.Event()
    release_first = threading.Event()
    calls = []

    def overlapping_walk(top, **_kwargs):
        calls.append(top)
        yield top, [], ["a.jpg"]
        if len(calls) == 1:
            first_paused.set()
            release_first.wait(synchronization_timeout(5))

    monkeypatch.setattr(new_images_module, "safe_scan_walk", overlapping_walk)
    monkeypatch.setattr(new_images_module, "_STALLED_WALKS", {})
    monkeypatch.setattr(new_images_module, "_STALLED_WALK_PATHS", set())
    results = []
    gates = [_FakeReachability(), _FakeReachability()]

    def invoke(gate):
        results.append(new_images_module._walk_root_bounded(
            new_images_module._RootWalk(root_path, gate.mount_root, gate),
            set(), set(), new_images_module._WalkProgress(None, 250, 0, 0, 0), 2,
        ))

    first = threading.Thread(target=invoke, args=(gates[0],))
    second = threading.Thread(target=invoke, args=(gates[1],))
    first.start()
    assert first_paused.wait(synchronization_timeout(2))
    second.start()
    time.sleep(0.1)
    assert second.is_alive(), "the overlapping caller should wait for the active walk"
    assert gates[1].marked_offline == []
    release_first.set()
    first.join(synchronization_timeout(2))
    second.join(synchronization_timeout(2))

    assert not first.is_alive() and not second.is_alive()
    assert len(calls) == 2
    assert all(result is not None for result in results)
    assert gates[0].marked_offline == gates[1].marked_offline == []


def test_overlapping_waiter_rechecks_offline_verdict_before_second_walk(
        tmp_path, monkeypatch):
    """A predecessor's ENOTCONN verdict stops its waiter from walking again."""
    import errno
    import threading
    import time

    import new_images as new_images_module

    root_path = str(tmp_path / "shared")
    first_started = threading.Event()
    release_first = threading.Event()
    calls = []

    class SharedReachability:
        mount_root = "/Volumes/Fake"

        def __init__(self):
            self.offline = False
            self.checked = []

        def check(self, path):
            self.checked.append(path)
            return self.mount_root, not self.offline

        def mark_offline(self, root):
            assert root == self.mount_root
            self.offline = True

    def first_walk_goes_offline(top, onerror=None, **_kwargs):
        calls.append(top)
        if len(calls) == 1:
            first_started.set()
            release_first.wait(synchronization_timeout(5))
            onerror(OSError(errno.ENOTCONN, "offline", top))
        if False:
            yield None

    monkeypatch.setattr(new_images_module, "safe_scan_walk", first_walk_goes_offline)
    monkeypatch.setattr(new_images_module, "_STALLED_WALKS", {})
    monkeypatch.setattr(new_images_module, "_STALLED_WALK_PATHS", set())
    gate = SharedReachability()
    results = []

    def invoke():
        results.append(new_images_module._walk_root_bounded(
            new_images_module._RootWalk(root_path, gate.mount_root, gate),
            set(), set(), new_images_module._WalkProgress(None, 250, 0, 0, 0), 2,
        ))

    first = threading.Thread(target=invoke)
    second = threading.Thread(target=invoke)
    first.start()
    assert first_started.wait(synchronization_timeout(2))
    second.start()
    time.sleep(0.1)
    release_first.set()
    first.join(synchronization_timeout(2))
    second.join(synchronization_timeout(2))

    assert not first.is_alive() and not second.is_alive()
    assert results == [None, None]
    assert calls == [root_path], "waiter must not start a second filesystem walk"
    assert len(gate.checked) == 1


def test_root_enoent_is_offline_but_descendant_enoent_is_tolerated(
        tmp_path, monkeypatch):
    import errno

    import new_images as new_images_module

    root_path = str(tmp_path / "share")
    gate = _FakeReachability()
    monkeypatch.setattr(new_images_module, "_STALLED_WALKS", {})
    monkeypatch.setattr(new_images_module, "_STALLED_WALK_PATHS", set())

    def missing_root(top, onerror=None, **_kwargs):
        onerror(OSError(errno.ENOENT, "gone", top))
        if False:
            yield None

    monkeypatch.setattr(new_images_module, "safe_scan_walk", missing_root)
    assert new_images_module._walk_root_bounded(
        new_images_module._RootWalk(root_path, gate.mount_root, gate),
        set(), set(), new_images_module._WalkProgress(None, 250, 0, 0, 0), 2,
    ) is None
    assert gate.marked_offline == [gate.mount_root]

    gate.marked_offline.clear()

    def missing_child(top, onerror=None, **_kwargs):
        onerror(OSError(errno.ENOENT, "gone", os.path.join(top, "child")))
        yield top, [], []

    monkeypatch.setattr(new_images_module, "safe_scan_walk", missing_child)
    assert new_images_module._walk_root_bounded(
        new_images_module._RootWalk(root_path, gate.mount_root, gate),
        set(), set(), new_images_module._WalkProgress(None, 250, 0, 0, 0), 2,
    ) == ([], 0, 0)
    assert gate.marked_offline == []


def test_descendant_windows_network_loss_aborts_root(tmp_path, monkeypatch):
    import errno

    import new_images as new_images_module

    root_path = str(tmp_path / "share")
    gate = _FakeReachability()
    monkeypatch.setattr(new_images_module, "_STALLED_WALKS", {})
    monkeypatch.setattr(new_images_module, "_STALLED_WALK_PATHS", set())

    def disconnected_child(top, onerror=None, **_kwargs):
        exc = OSError(errno.ENOENT, "network name deleted", os.path.join(top, "child"))
        exc.winerror = 64
        onerror(exc)
        if False:
            yield None

    monkeypatch.setattr(new_images_module, "safe_scan_walk", disconnected_child)
    assert new_images_module._walk_root_bounded(
        new_images_module._RootWalk(root_path, gate.mount_root, gate),
        set(), set(), new_images_module._WalkProgress(None, 250, 0, 0, 0), 2,
    ) is None
    assert gate.marked_offline == [gate.mount_root]


def test_count_progress_and_totals_unchanged_by_worker_thread(db_with_workspace):
    """The worker-thread walk keeps the caller-visible contract: exact totals,
    monotonic progress, final ``(checked, new)`` event, cross-root dedupe."""
    from new_images import count_new_images_for_workspace

    db, ws_id, tmp_path = db_with_workspace
    for name in ("a", "b"):
        root = tmp_path / name
        for i in range(4):
            _touch_image(str(root / f"IMG_{i}.JPG"))
        workspace_folders.add_folder(db, str(root), name=name)
    events = []
    result = count_new_images_for_workspace(
        db, ws_id, progress_callback=lambda c, n: events.append((c, n)), progress_every=3,
    )
    assert result["new_count"] == 8
    assert events[-1] == (8, 8)
    for prev, nxt in zip(events, events[1:], strict=False):
        assert nxt >= prev


def test_count_new_images_stamps_when_the_walk_ran(db_with_workspace):
    """The banner shows this time whenever a root was skipped, so a recheck
    of a still-offline volume can be told apart from a stale sentence."""
    import time

    db, ws_id, tmp_path = db_with_workspace
    root = tmp_path / "USA2026"
    _touch_image(str(root / "IMG_0001.JPG"))
    workspace_folders.add_folder(db, str(root), name="USA2026")

    from new_images import count_new_images_for_workspace
    before = time.time()
    result = count_new_images_for_workspace(db, ws_id)

    assert before <= result["checked_at"] <= time.time()


def test_forget_stalled_walks_lets_a_wedged_root_be_rewalked(tmp_path, monkeypatch):
    """A walk abandoned by the stall watchdog makes every later check report
    its root offline without walking. An explicit recheck has to be able to
    walk again, or "Check again" answers from the registry without touching
    the share the user just remounted."""
    import threading

    import new_images as new_images_module

    root_path = str(tmp_path / "share")
    os.makedirs(root_path)
    gate = _FakeReachability()
    monkeypatch.setattr(new_images_module, "_STALLED_WALKS", {})
    monkeypatch.setattr(new_images_module, "_STALLED_WALK_PATHS", set())
    monkeypatch.setattr(new_images_module, "_FORGOTTEN_STALLED_WALKS", set())

    release = threading.Event()
    wedged = threading.Thread(target=lambda: release.wait(synchronization_timeout(10)), daemon=True)
    wedged.start()
    new_images_module._STALLED_WALKS[root_path] = wedged
    new_images_module._STALLED_WALK_PATHS.add(root_path)

    args = (
        new_images_module._RootWalk(root_path, gate.mount_root, gate),
        set(), set(), new_images_module._WalkProgress(None, 250, 0, 0, 0), 2,
    )
    try:
        assert new_images_module._walk_root_bounded(*args) is None
        assert gate.marked_offline == [gate.mount_root]

        new_images_module.forget_stalled_walks()
        gate.marked_offline.clear()

        assert new_images_module._walk_root_bounded(*args) == ([], 0, 0)
        assert gate.marked_offline == []
        # The wedged worker still counts against the walk cap while it lives.
        assert wedged in new_images_module._FORGOTTEN_STALLED_WALKS
    finally:
        release.set()
        wedged.join(synchronization_timeout(5))


def test_walk_quotes_the_reachability_generation_it_started_under(
    tmp_path, monkeypatch,
):
    """The generation snapshot is taken before any root is touched, so an
    outage the walk reports later can be recognised as pre-clear."""
    import errno

    import new_images as new_images_module

    class _GenerationGate(_FakeReachability):
        def __init__(self):
            super().__init__()
            self.generation = 7
            self.marked_generations = []

        def current_generation(self):
            return self.generation

        def mark_offline(self, root, generation=None):
            self.marked_offline.append(root)
            self.marked_generations.append(generation)

    root_path = str(tmp_path / "share")
    gate = _GenerationGate()
    monkeypatch.setattr(new_images_module, "_STALLED_WALKS", {})
    monkeypatch.setattr(new_images_module, "_STALLED_WALK_PATHS", set())

    def dead_share(top, onerror=None, **_kwargs):
        onerror(OSError(errno.ENOTCONN, "socket is not connected", top))
        if False:
            yield None

    monkeypatch.setattr(new_images_module, "safe_scan_walk", dead_share)
    assert new_images_module._walk_root_bounded(
        new_images_module._RootWalk(
            root_path, gate.mount_root, gate,
            reachability_generation=gate.current_generation(),
        ),
        set(), set(), new_images_module._WalkProgress(None, 250, 0, 0, 0), 2,
    ) is None
    assert gate.marked_generations == [7]


def test_a_walk_that_stalls_during_the_recheck_does_not_block_it(
    tmp_path, monkeypatch,
):
    """The window a one-shot sweep cannot close: a walk already hung when the
    user clicks, whose watchdog fires just after ``forget_stalled_walks``. It
    dates from before the remount, so the fresh walk must retire it rather
    than report the root offline on its behalf."""
    import threading

    import new_images as new_images_module

    root_path = str(tmp_path / "share")
    os.makedirs(root_path)
    gate = _FakeReachability()
    monkeypatch.setattr(new_images_module, "_STALLED_WALKS", {})
    monkeypatch.setattr(new_images_module, "_STALLED_WALK_PATHS", set())
    monkeypatch.setattr(new_images_module, "_STALLED_WALK_EPOCHS", {})
    monkeypatch.setattr(new_images_module, "_FORGOTTEN_STALLED_WALKS", set())

    release = threading.Event()
    wedged = threading.Thread(target=lambda: release.wait(synchronization_timeout(10)), daemon=True)
    wedged.start()
    epoch_at_walk_start = new_images_module._current_walk_epoch()

    try:
        # The recheck lands while the old walk is hung but not yet stalled...
        new_images_module.forget_stalled_walks()
        # ...and only then does its watchdog register the root.
        new_images_module._STALLED_WALKS[root_path] = wedged
        new_images_module._STALLED_WALK_PATHS.add(root_path)
        new_images_module._STALLED_WALK_EPOCHS[root_path] = epoch_at_walk_start

        assert new_images_module._walk_root_bounded(
            new_images_module._RootWalk(root_path, gate.mount_root, gate),
            set(), set(), new_images_module._WalkProgress(None, 250, 0, 0, 0), 2,
        ) == ([], 0, 0)
        assert gate.marked_offline == []
        assert wedged in new_images_module._FORGOTTEN_STALLED_WALKS
    finally:
        release.set()
        wedged.join(synchronization_timeout(5))


def test_staged_exclusion_resolves_an_alias_below_a_mount(monkeypatch, tmp_path):
    import new_images
    import volume_reachability

    root = str(tmp_path / "NAS" / "archive-alias")
    source = str(tmp_path / "NAS" / "archive" / "day")
    monkeypatch.setattr(volume_reachability, "resolve_alias_lexically", lambda path: path)
    probes = []

    def target(path):
        probes.append(path)
        return "archive" if new_images._path_key(path) == new_images._path_key(root) else None

    monkeypatch.setattr(volume_reachability, "_bounded_link_target", target)
    covering, excluded = new_images._staged_exclusions_for_root(
        root, [(source, {new_images._path_key(source)})],
    )
    assert covering is None
    assert new_images._path_key(os.path.join(root, "day")) in excluded
    assert any(new_images._path_key(path) == new_images._path_key(root) for path in probes)


def test_staged_alias_probe_timeout_leaves_the_root_unchecked(monkeypatch):
    import new_images
    import volume_reachability

    monkeypatch.setattr(volume_reachability, "resolve_alias_bounded", lambda path: None)
    with pytest.raises(new_images._RootOffline):
        new_images._staged_exclusions_for_root("/Volumes/NAS/alias", [("/Volumes/NAS/day", {"/Volumes/NAS/day"})])


def test_staged_alias_timeout_reports_root_unreachable(db_with_workspace, monkeypatch):
    import new_images
    import volume_reachability

    db, ws_id, tmp_path = db_with_workspace
    root = tmp_path / "archive"
    _touch_image(str(root / "new.jpg"))
    workspace_folders.add_folder(db, str(root), name="archive")
    _record_staged_source(db, root / "day", tmp_path / "local")
    monkeypatch.setattr(volume_reachability, "resolve_alias_bounded", lambda path: None)
    result = new_images.count_new_images_for_workspace(db, ws_id)
    assert result["new_count"] == 0
    assert result["unreachable_roots"] == [str(root)]
    assert result["per_root"][0]["unreachable"] is True


def test_offline_staged_share_does_not_hide_unrelated_local_images(db_with_workspace, monkeypatch):
    import new_images
    import volume_reachability

    db, ws_id, tmp_path = db_with_workspace
    root = tmp_path / "archive"
    _touch_image(str(root / "new.jpg"))
    workspace_folders.add_folder(db, str(root), name="archive")
    source = "/Volumes/offline/day"
    _record_staged_source(db, source, tmp_path / "local")
    monkeypatch.setattr(volume_reachability, "resolve_alias_bounded",
                        lambda path: None if path == source else path)
    monkeypatch.setattr(volume_reachability, "mount_root_candidates",
                        lambda path: ["/Volumes/offline"] if path == source else [])
    result = new_images.count_new_images_for_workspace(db, ws_id)
    assert result["new_count"] == 1
    assert result["unreachable_roots"] == []


def test_staged_sources_are_resolved_once_across_workspace_roots(db_with_workspace, monkeypatch):
    import new_images
    import volume_reachability

    db, ws_id, tmp_path = db_with_workspace
    for name in ("one", "two"):
        root = tmp_path / name
        _touch_image(str(root / "new.jpg"))
        workspace_folders.add_folder(db, str(root), name=name)
    source = str(tmp_path / "staged")
    _record_staged_source(db, source, tmp_path / "local")
    calls = []
    def resolve(path):
        calls.append(path)
        return path
    monkeypatch.setattr(volume_reachability, "resolve_alias_bounded", resolve)
    result = new_images.count_new_images_for_workspace(db, ws_id)
    assert result["new_count"] == 2
    assert calls.count(source) == 1
