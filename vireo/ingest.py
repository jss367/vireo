"""Smart ingest: copy and organize photos from external source to destination."""

import contextlib
import errno
import itertools
import logging
import os
import posixpath
import sys
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

from image_loader import (
    IMAGE_EXTENSIONS,
    RAW_EXTENSIONS,
    SUPPORTED_EXTENSIONS,
    is_excluded_scan_path,
    safe_iter_dir,
    safe_scan_walk,
)
from import_dedup import (
    CatalogIndex,
    DuplicateChecker,
    source_capture_timestamps,
    stored_metadata_key,
)
from scanner import ScanCancelled, compute_file_hash
from sidecar_identity import sidecar_slot_taken
from staged_copy import copy_via_temp

log = logging.getLogger(__name__)

_WINDOWS = sys.platform == "win32"
_METADATA_PREP_BATCH_SIZE = 100
# Failure lines kept on the result; ``failed`` and ``errors_total`` count the rest.
_MAX_INGEST_ERRORS = 50


def _escape_sql_like(s):
    """Escape SQL LIKE wildcard metacharacters in a literal string.

    SQLite's LIKE treats ``%`` and ``_`` as wildcards unconditionally. The
    ESCAPE clause lets us declare an escape character so a literal ``%``
    or ``_`` in the pattern is matched literally. We pair this helper with
    ``... LIKE ? ESCAPE '\\'`` at the call site.
    """
    return s.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


def _slash_normpath(s):
    # On Windows, both ``\`` and ``/`` are valid separators and stored paths
    # may use either; replace backslashes first, then collapse ``..`` segments
    # with posixpath.normpath so the prefix check in _path_under_root works
    # regardless of which separator the caller used.
    #
    # On POSIX, ``\`` is a valid filename character rather than a separator.
    # Converting it would conflate a literal sibling like ``/photos\archive``
    # (one folder whose name happens to contain a backslash) with a child of
    # ``/photos``, letting it slip through the subtree containment check.
    # Run posixpath.normpath directly so backslashes stay literal.
    raw = str(s)
    if _WINDOWS and len(raw) == 2 and raw[1] == ":" and raw[0].isalpha():
        # ``C:`` (drive letter and colon, no separator) is drive-relative:
        # it means the current directory on drive C, NOT the root of C
        # drive. Resolve via os.path.abspath so the prefix check
        # distinguishes ``C:`` from ``C:\`` — without this, both collapse
        # to ``c:`` and every ``C:\...`` row is wrongly accepted as inside
        # a destination given as ``C:``.
        raw = os.path.abspath(raw)
    normalized = posixpath.normpath(raw.replace("\\", "/") if _WINDOWS else raw)
    return "" if normalized == "." else normalized.rstrip("/")


def _case_fold_path(s):
    """Case-fold a path for comparison when the host filesystem is
    case-insensitive (Windows NTFS/FAT). On POSIX hosts this is a no-op,
    preserving case-sensitive matching.

    The previous ``Path(...).is_relative_to(...)`` containment check was
    case-insensitive on ``WindowsPath``; the slash-string comparison in
    ``_path_under_root`` is not, so without this fold a destination passed
    as ``c:\\photos`` would fail to match folder rows scanned as
    ``C:\\Photos\\...`` and ``duplicate_folders`` would come back empty.
    """
    return s.lower() if _WINDOWS else s


def _path_under_root(candidate, root):
    candidate_norm = _case_fold_path(_slash_normpath(candidate))
    root_norm = _case_fold_path(_slash_normpath(root))
    if root_norm in {"", "/"}:
        if _WINDOWS:
            # On Windows, a destination given as ``/`` or ``\`` is
            # drive-relative: it means the current drive root (e.g. ``C:\``),
            # not every drive or UNC share. Resolve to the absolute drive
            # root via ``os.path.abspath`` and recheck containment so a
            # folder row on ``D:\...`` or ``\\server\share\...`` isn't
            # accepted into a destination the user gave as ``/`` and then
            # leaked into ``duplicate_folders`` for the restricted scan.
            drive_root = _case_fold_path(_slash_normpath(os.path.abspath(root)))
            if drive_root and drive_root not in {"", "/"}:
                return (
                    candidate_norm == drive_root
                    or candidate_norm.startswith(drive_root + "/")
                )
        return os.path.isabs(os.path.normpath(candidate))
    return candidate_norm == root_norm or candidate_norm.startswith(root_norm + "/")


def _is_unsafe_path(s):
    """Check if a path string could escape the destination directory."""
    if not s:
        return False
    # Reject backslashes (Windows traversal), absolute paths, '..' segments,
    # and colons (Windows drive-relative paths like C:2026 or C:%Y)
    if s.startswith("/") or "\\" in s or ":" in s:
        return True
    p = Path(s)
    if p.is_absolute():
        return True
    return ".." in p.parts


def _sanitize_template(template):
    """Reject folder templates that could escape the destination directory."""
    if template and _is_unsafe_path(template):
        raise ValueError(f"unsafe folder template: {template!r}")
    return template


# The date-folder formats offered as one-click presets on the import and move
# pages. Kept here beside ``build_destination_path`` so the UI's example
# labels are rendered by the same code that builds the real folders.
FOLDER_TEMPLATE_PRESETS = (
    "%Y/%Y-%m-%d",
    "%Y/%m/%d",
    "%Y/%m",
    "%Y",
    "%Y-%m-%d",
)

IMPORT_FILE_TYPE_TEMPLATES = (
    "{file_type}/%Y/%Y-%m-%d",
    "%Y/%Y-%m-%d/{file_type}",
    "{file_type}",
)


def destination_file_type(source_file):
    """Stable folder names, shared by all imports and their previews."""
    extension = Path(source_file).suffix.lower()
    if extension in RAW_EXTENSIONS:
        return "RAW"
    if extension in {".jpg", ".jpeg"}:
        return "JPEG"
    if extension in {".tif", ".tiff"}:
        return "TIFF"
    return extension[1:].upper() if extension in IMAGE_EXTENSIONS else "OTHER"


DESTINATION_FILE_TYPES = tuple(sorted(
    {destination_file_type("photo" + ext) for ext in SUPPORTED_EXTENSIONS} | {"OTHER"}
))


def destination_file_types_for(file_types):
    """Destination category folders an import with ``file_types`` can produce.

    Mirrors the extension filter in ``selected_source_files``: a RAW-only run
    can only ever create a ``RAW`` folder, so mount-overlap guards that iterate
    every category (``JPEG``, ``TIFF``, …) would reject configurations the run
    can't actually land in. ``file_types`` accepts the same values the import
    endpoints do — ``"both"`` (any supported extension), ``"raw"``, ``"jpeg"``,
    or an explicit list of extensions.
    """
    if isinstance(file_types, list):
        allowed = {str(ext).lower() for ext in file_types}
    elif file_types == "raw":
        allowed = RAW_EXTENSIONS
    elif file_types == "jpeg":
        allowed = IMAGE_EXTENSIONS
    else:
        allowed = SUPPORTED_EXTENSIONS
    return tuple(sorted(
        {destination_file_type("photo" + ext) for ext in allowed}
    ))


def folder_template_samples(timestamps, templates=FOLDER_TEMPLATE_PRESETS):
    """Render each preset folder template against a real capture time.

    The UI labels each preset with an example folder name, and users read that
    example as "this is what my folder will be called" — so it has to be a
    folder the operation will really create, not an illustrative constant.
    (It was a hardcoded ``2026-07-12`` copied from a test fixture, which sat
    inches from a resulting-folders panel showing a different date. See
    CORE_PHILOSOPHY.md, "No black boxes".)

    The earliest capture time wins. Rendered paths sort chronologically for
    every preset here, so the sample is also the first folder the
    resulting-folders preview lists.

    Args:
        timestamps: iterable of datetimes, ``None`` for photos with no
            usable capture time.
        templates: strftime formats to render. Defaults to the UI presets.

    Returns:
        dict with ``samples`` (template -> rendered folder name),
        ``sample_date`` (ISO string or None), and ``dated_count``. Templates
        that cannot render safely are omitted from ``samples`` rather than
        raising — a bad custom preset must not take the whole preview down.
    """
    dated = sorted(t for t in timestamps if t is not None)
    sample_dt = dated[0] if dated else None
    samples = {}
    for template in templates:
        try:
            samples[template] = build_destination_path(sample_dt, template)
        except ValueError:
            continue
    return {
        "samples": samples,
        "sample_date": sample_dt.isoformat() if sample_dt else None,
        "dated_count": len(dated),
    }


def build_destination_path(exif_timestamp, template="%Y/%Y-%m-%d", source_file=None):
    """Build a relative folder from capture time and optional file type.

    Args:
        exif_timestamp: datetime object from EXIF, or None
        template: strftime format string, optionally containing {file_type}
        source_file: file path, required when the template uses {file_type}

    Returns:
        Relative path string. Missing dates use "unsorted", or
        "{file_type}/unsorted" for templates combining file type and date.
    """
    _sanitize_template(template)
    if "{file_type}" in template:
        if source_file is None:
            raise ValueError("file-type folder templates require a source file")
        file_type = destination_file_type(source_file)
        template = template.replace("{file_type}", file_type)
        # Keep undated files separated too. Type-only (or literal) templates
        # need no date, so they retain their chosen structure.
        if exif_timestamp is None:
            return f"{file_type}/unsorted" if "%" in template else template
    if exif_timestamp is None:
        return "unsorted"
    result = exif_timestamp.strftime(template)
    # Double-check the rendered result is still safe
    if result and _is_unsafe_path(result):
        raise ValueError(f"folder template produced unsafe path: {result!r}")
    return result


def _metadata_batches(files, pause_callback=None):
    """Bound metadata I/O between checkpoints without parking a subprocess."""
    if pause_callback is None:
        yield files
        return
    for start in range(0, len(files), _METADATA_PREP_BATCH_SIZE):
        pause_callback()
        yield files[start:start + _METADATA_PREP_BATCH_SIZE]


def _source_file_timestamps(files, capture_times=None, pause_callback=None):
    """Resolve timestamps for date-folder planning.

    EXIF capture time first (lightweight reader, then batched ExifTool —
    see import_dedup.source_capture_timestamps), falling back to file
    modification time. The mtime fallback is fine here because these
    timestamps only pick destination folders; duplicate identity uses the
    EXIF-only map directly. Pass ``capture_times`` (a str(path) -> datetime
    map) to reuse already-resolved EXIF reads instead of re-reading.
    """
    if capture_times is not None:
        timestamps = {f: capture_times.get(str(f)) for f in files}
    else:
        timestamps = {}
        for batch in _metadata_batches(files, pause_callback):
            timestamps.update(source_capture_timestamps(batch))

    for source_file, exif_dt in timestamps.items():
        if pause_callback:
            pause_callback()
        if exif_dt is None:
            with contextlib.suppress(OSError, ValueError, OverflowError):
                timestamps[source_file] = datetime.fromtimestamp(
                    source_file.stat().st_mtime
                )
    return timestamps


def preview_destination(sources, destination, folder_template="%Y/%Y-%m-%d",
                        file_types="both", recursive=True, exclude_paths=None):
    """Dry-run preview of destination folder structure.

    Scans source files, reads EXIF timestamps, and groups them by the
    folder template without copying anything.

    Returns:
        dict with folders list, total_photos, total_folders,
        new_folders, existing_folders
    """
    all_files = []
    for src in sources:
        all_files.extend(discover_source_files(src, file_types, recursive=recursive))
    if exclude_paths:
        skip = set(exclude_paths)
        all_files = [f for f in all_files if str(f) not in skip]

    timestamps = _source_file_timestamps(all_files)
    folder_counts = {}
    file_destinations = []
    for source_file in all_files:
        rel_folder = build_destination_path(timestamps.get(source_file), folder_template, source_file)
        if not rel_folder:
            rel_folder = "."
        folder_counts[rel_folder] = folder_counts.get(rel_folder, 0) + 1
        file_destinations.append({
            "path": str(source_file),
            "folder": rel_folder,
            "full_folder": str(
                Path(destination)
                if rel_folder == "."
                else Path(destination) / rel_folder
            ),
        })

    dest_path = Path(destination)
    folders = []
    for path in sorted(folder_counts):
        check_path = dest_path if path == "." else dest_path / path
        folders.append({
            "path": path,
            "full_path": str(check_path),
            "count": folder_counts[path],
            "exists": check_path.is_dir(),
        })

    new_count = sum(1 for f in folders if not f["exists"])
    existing_count = sum(1 for f in folders if f["exists"])

    template_samples = folder_template_samples(timestamps.values())
    # Use a folder an actual source file would produce, including its type.
    for template in IMPORT_FILE_TYPE_TEMPLATES:
        examples = [build_destination_path(timestamps.get(f), template, f) for f in all_files]
        if examples:
            template_samples["samples"][template] = min(examples)

    return {
        "folders": folders,
        "total_photos": len(all_files),
        "total_folders": len(folders),
        "new_folders": new_count,
        "existing_folders": existing_count,
        "files": file_destinations,
        # Real example folder names for the template dropdown, resolved from
        # the very timestamps grouped above so the labels and the folder list
        # can never disagree.
        "template_samples": template_samples,
    }


def _source_root_unwalkable(source_path, onerror):
    """Whether discovery must refuse the source root without walking it.

    Reports the refusal to ``onerror`` (when given) as a synthetic
    ``OSError`` so the import ledger never treats it as a clean, empty
    enumeration.
    """
    # prune_scan_dirs filters only children of the walked root; if the
    # selected source is, or sits inside, an other-app data bundle (e.g.
    # user picks ``~/Pictures/Photos Library.photoslibrary`` or a child
    # like ``.../Photos Library.photoslibrary/originals`` as an import
    # source), os.walk would still open it and trip the macOS TCC prompt.
    # This must run BEFORE ``source_path.is_dir()`` — is_dir follows
    # symlinks and stat's the target, so for a directly selected bundle
    # (or a symlink to one) the existence test alone is enough to trip TCC.
    if is_excluded_scan_path(source_path):
        # Root is an excluded data-bundle. Legacy ingest() and the
        # UI-preview callers silently drop these (they picked the wrong
        # thing; no user contract to enumerate it). But when import_job
        # passes an ``onerror`` collector it is holding safe_to_format
        # against every enumeration being provably clean; a source root
        # we refuse to walk is exactly the case where the pill would
        # otherwise go green over a card whose files were never seen.
        # Emit a synthetic OSError so the ledger records it as a
        # discovery failure.
        if onerror is not None:
            onerror(PermissionError(
                errno.EACCES,
                "source is an excluded data bundle",
                str(source_path),
            ))
        return True
    if not source_path.is_dir():
        # Root does not resolve to a directory: nonexistent, unmounted
        # removable media, permission-denied on the root, or a plain
        # file. Same reasoning as above — silent [] hides "we saw
        # nothing" from safe_to_format. Emit a synthetic OSError for
        # onerror callers so discover'd == 0 is treated as unsafe.
        if onerror is not None:
            onerror(FileNotFoundError(
                errno.ENOENT,
                "source is not an accessible directory",
                str(source_path),
            ))
        return True
    return False


def _allowed_source_extensions(file_types):
    """The suffixes ``discover_source_files`` keeps for ``file_types``."""
    if isinstance(file_types, list):
        allowed = {ext.lower() for ext in file_types}
    elif file_types == "raw":
        allowed = RAW_EXTENSIONS
    elif file_types == "jpeg":
        allowed = IMAGE_EXTENSIONS
    else:
        allowed = SUPPORTED_EXTENSIONS
    return allowed


def _walk_candidate_paths(source_path, onerror, cancel_check, report_progress):
    """Yield every file path below ``source_path``, streamed from the walk."""
    # cancel_check is threaded into safe_scan_walk itself so pause
    # and cancel fire not just between directories but between
    # scandir entries too. A single very large directory (a media
    # dump with 1M+ files) would otherwise keep the walker inside
    # its ``os.scandir`` loop for the full enumeration, so
    # per-yield checks here can't see the cancel until every
    # entry has been classified. The outer per-directory check
    # below still guards the interval between yield resumption
    # and the next scandir call.
    #
    # ``on_scandir_batch`` rides the same 256-entry checkpoint so
    # a directory that streams millions of entries still emits
    # discovery heartbeats before it finally yields. Without this
    # the Jobs UI would show one initial phase event and then
    # nothing until the whole enumeration finished — looking
    # stalled during the largest single-directory case.
    walked = enumerate(safe_scan_walk(
        str(source_path), onerror=onerror, cancel_check=cancel_check,
        on_scandir_batch=report_progress,
    ), start=1)
    for dirs_walked, (dirpath, _dirnames, filenames) in walked:
        if cancel_check is not None and cancel_check():
            raise ScanCancelled("file discovery cancelled")
        # A source dominated by empty (or all-filtered) subtrees
        # would otherwise never advance the outer per-candidate
        # loop, so a discovery pass could walk thousands of
        # directories without emitting a single heartbeat. Fire
        # the callback periodically here so the UI stays alive
        # during long directory-only traversals — the counts
        # don't change (no new candidate was seen) but the
        # heartbeat proves the walk is still making progress.
        if not filenames and (dirs_walked % 64) == 0:
            report_progress()
        for name in filenames:
            yield Path(dirpath) / name


def discover_source_files(
    source_dir, file_types: str | list[str] = "both", recursive=True, onerror=None,
    cancel_check=None, progress_callback=None,
):
    """Discover image files in source directory.

    Args:
        source_dir: path to source directory (e.g., SD card mount)
        file_types: "raw", "jpeg", "both", or a list of extensions
            (e.g. [".jpg", ".nef"])
        recursive: if True (default), scan subfolders; if False, only scan root
        onerror: optional callable ``onerror(OSError)`` invoked when the
            underlying walk cannot enter or list a directory (permission
            denied, TCC block, unreadable removable-media subtree, etc.).
            Silently swallowing these hides sources from the enumeration
            and lets ``safe_to_format`` go green over a card whose files
            were never seen; the import job passes a collector that flips
            the ledger unsafe.
        cancel_check: optional callable returning truthy when discovery should
            stop. Checked while walking so large sources remain cancellable.
        progress_callback: optional ``callback(checked, found)`` invoked every
            500 directory entries and once at completion.

    Returns:
        Sorted list of Path objects for matching files
    """
    source_path = Path(source_dir)
    if _source_root_unwalkable(source_path, onerror):
        return []

    allowed = _allowed_source_extensions(file_types)

    files = []
    checked = 0

    if recursive:
        # safe_scan_walk skips other-app data bundles (e.g.
        # "Photos Library.photoslibrary") without stat-following any
        # symlinked child that points at one — picking ~/Pictures as an
        # import source would otherwise walk the whole Photos library and
        # re-trip the macOS "access data from other apps" prompt.
        #
        # Stream the walk into the filter below rather than collecting
        # every walked path first: a source like a home directory or
        # external disk root can yield millions of non-image filenames,
        # and materializing those would make memory grow with the whole
        # tree (and stall the preview before any photo is copied). The
        # previous Path.rglob path was likewise consumed lazily by
        # ``sorted()``.
        def _report_progress():
            if progress_callback is not None:
                progress_callback(checked, len(files))

        candidates = _walk_candidate_paths(
            source_path, onerror, cancel_check, _report_progress,
        )
    else:
        # safe_iter_dir drops excluded bundle children before the
        # is_file() filter below would stat them. With recursion off, a
        # source like ~/Pictures still contains ``Photos
        # Library.photoslibrary`` (or a symlink to one) as a direct
        # child; a bare iterdir + is_file() would stat that bundle and
        # re-trip the macOS "access data from other apps" TCC prompt
        # this guard exists to avoid, even though the extension filter
        # would have rejected it afterwards. ``safe_iter_dir`` is itself
        # a generator — pass it straight through to the filter so we
        # don't materialize the directory listing twice.
        candidates = safe_iter_dir(str(source_path), onerror=onerror)
    for f in candidates:
        checked += 1
        if cancel_check is not None and cancel_check():
            raise ScanCancelled("file discovery cancelled")
        # Cheap name/suffix filters run before is_file() so that a source
        # dominated by non-image files (a home directory, a network mount)
        # doesn't cost one filesystem stat per irrelevant entry — that's
        # millions of remote metadata ops on the wrong kind of tree.
        if (
            not f.name.startswith(".")
            and f.suffix.lower() in allowed
            and f.is_file()
        ):
            files.append(f)
        if progress_callback is not None and checked % 500 == 0:
            progress_callback(checked, len(files))
    if progress_callback is not None:
        progress_callback(checked, len(files))
    return sorted(files)




def ingest(
    source_dir,
    destination_dir,
    db,
    file_types="both",
    folder_template="%Y/%Y-%m-%d",
    skip_duplicates=True,
    progress_callback=None,
    extra_known_hashes=None,
    skip_paths=None,
    recursive=True,
    verify_by_hash=False,
    duplicate_checker=None,
    pause_callback=None,
):
    """Copy and organize photos from source to destination.

    Args:
        source_dir: path to source (e.g., /Volumes/SD_CARD)
        destination_dir: path to destination (e.g., /Volumes/NAS/Photos)
        db: Database instance (used for duplicate identity lookup)
        file_types: "raw", "jpeg", or "both"
        folder_template: strftime format for destination subfolder
        skip_duplicates: if True, skip files that duplicate a cataloged
            photo. By default duplicates are identified by metadata —
            (filename, size, EXIF capture time) — with a content-hash
            fallback for files whose metadata is missing or placeholder;
            see import_dedup for the exact rules and failure modes.
        progress_callback: optional callable(current, total, filename), invoked
            once per completed source file (copied, skipped, or failed).
            Callback exceptions propagate to the caller.
        extra_known_hashes: optional set of content hashes to treat as
            known in addition to the catalog. Kept for callers that only
            have hashes; note it disables the size shortcut on the hash
            fallback. Prefer passing a shared ``duplicate_checker``.
        verify_by_hash: if True, identify duplicates by content hash alone
            (reads every byte of every source file — the historical exact
            behavior).
        duplicate_checker: optional import_dedup.DuplicateChecker to use
            (and mutate) instead of building one from ``db``. Pass a shared
            instance when calling ingest() in a loop so files copied by
            earlier iterations are treated as duplicates by later ones even
            though they have not been scanned into the DB yet. Its
            ``verify_by_hash`` takes precedence over the argument above.

    Returns:
        dict with counts (copied, skipped_duplicate, failed, total), ``ok``
        (False when any file was not copied) and ``errors``, one
        "<card file>: <reason>" line per failed file, capped at
        ``_MAX_INGEST_ERRORS`` with the full count in ``errors_total``.
    """
    def discovery_checkpoint():
        pause_callback()
        return False  # Cancellation unwinds through the supplied callback.

    discovery_options = {"recursive": recursive}
    if pause_callback:
        discovery_options["cancel_check"] = discovery_checkpoint
    files = discover_source_files(source_dir, file_types, **discovery_options)
    if skip_paths:
        files = [f for f in files if str(f) not in skip_paths]

    # Duplicate oracle over the whole catalog. A source file matching any
    # existing photo in the DB (even in another library root) is skipped
    # so we don't silently duplicate bytes on disk. See import_dedup for
    # the identity rules (metadata-first with hash fallback by default;
    # hash-everything when verify_by_hash).
    checker = None
    dup_token_folders: dict[tuple, set[str]] = {}
    if skip_duplicates:
        checker = duplicate_checker
        if checker is None:
            checker = DuplicateChecker(
                CatalogIndex.from_db(db), verify_by_hash=verify_by_hash,
            )
        if extra_known_hashes:
            checker.add_known_hashes(extra_known_hashes)
        dup_token_folders = _destination_duplicate_folders(db, destination_dir)

    run = _IngestRun(
        db, source_dir, files, destination_dir, folder_template, checker, dup_token_folders,
        progress_callback=progress_callback, pause_callback=pause_callback,
    )
    to_copy = run.partition_duplicates()
    run.resolve_timestamps(to_copy)
    run.copy_survivors(to_copy)
    return run.result()


def _destination_duplicate_folders(db, destination_dir):
    """Destination-scoped identity -> set-of-folder-paths map for populating
    the caller's post-ingest scan restrict_dirs. The same hash can
    legitimately appear in more than one destination subfolder (e.g.,
    the user copied the same photo into multiple date folders), and
    every matching folder needs to be walked so all of them get
    linked to the active workspace. Four guards, layered:
      1. SQL ``f.status IN ('ok', 'partial')`` — exclude folders the DB
         already knows are missing (cheap and visible to static
         analysis). Partially-scanned folders still contain valid
         indexed hashes, so we must consult them here to avoid
         re-importing bytes we already know about.
      2. SQL prefix match on ``f.path`` with an explicit ``ESCAPE``
         clause — rough subtree cut so we don't haul the whole
         library into memory on large DBs. Escaping is required
         because destination paths may legally contain SQL LIKE
         wildcard characters (``_`` and ``%``).
      3. Python slash-normalized component-prefix comparison — strict
         path-component matching that catches any residual LIKE wildcard
         leaks. ``os.path.normpath`` is applied first so ``..`` segments
         in a stored folder path can't lexically appear to be under the
         destination while actually resolving outside it.
      4. Python ``Path.is_dir`` on the raw stored path — catches
         stale ``status IN ('ok', 'partial')`` rows when the folder
         was deleted since the last scan and the caller didn't
         refresh folder health first.
    A folder passes only if all four guards agree.
    """
    # The SQL prefilter compares against ``dest_path_str`` (derived
    # from ``str(Path(destination_dir))``, i.e. raw lexical form minus
    # the trailing slash that ``Path`` already strips). We deliberately
    # do NOT apply ``os.path.normpath`` before querying: scanner.scan
    # persists folder paths via ``str(Path(...))``, which keeps ``..``
    # segments intact, so a library that was previously scanned with
    # an unnormalized root (e.g. ``/mnt/photos/../library``) stores
    # rows with those ``..`` segments in place. A pre-normalized query
    # string would silently drop those rows from the prefilter and
    # leave ``known_hash_folders`` empty for duplicate-only ingests
    # into such destinations. ``rstrip("/")`` is kept so the root
    # destination (``"/"``) produces LIKE prefix ``"/%"`` rather than
    # ``"//%"``.
    dest_path_str = str(Path(destination_dir))
    dup_token_folders: dict[tuple, set[str]] = {}
    for r in _destination_folder_rows(db, dest_path_str):
        folder_path = r["folder_path"]
        # Normalise both sides before the subtree check: a stored path
        # like "/dest/sub/../other" is lexically NOT relative to
        # "/dest/sub" but IS relative to "/dest". Without normpath,
        # is_relative_to gives the wrong answer for paths with ".."
        # segments that happen to share a prefix with dest.
        if not _path_under_root(folder_path, dest_path_str):
            continue
        if not Path(folder_path).is_dir():
            continue
        # Index the row under both identity forms — the checker may
        # match a source either way, and each match token must map to
        # the folders holding the original.
        if r["file_hash"] is not None:
            dup_token_folders.setdefault(
                ("hash", r["file_hash"]), set(),
            ).add(folder_path)
        row_key = stored_metadata_key(
            r["filename"], r["file_size"], r["timestamp"],
        )
        if row_key is not None:
            dup_token_folders.setdefault(
                ("key", row_key), set(),
            ).add(folder_path)
    return dup_token_folders


def _destination_folder_rows(db, dest_path_str):
    """Identity rows (photos and companions) in usable folders that the
    SQL prefilter places at or under ``dest_path_str``."""
    # Strip first so the LIKE prefix for root ("/") becomes "/%"
    # rather than "//%". The equality side falls back to "/" for root.
    # Backslashes are only normalized on Windows, where they are
    # separators; on POSIX they are literal filename characters and
    # converting them would match siblings like "/photos\archive"
    # against destination "/photos".
    if _WINDOWS:
        dest_path_sql_stripped = dest_path_str.replace("\\", "/").rstrip("/")
    else:
        dest_path_sql_stripped = dest_path_str.rstrip("/")
    dest_path_sql = dest_path_sql_stripped or "/"
    dest_like_prefix = _escape_sql_like(dest_path_sql_stripped) + "/%"
    # On Windows the filesystem is case-insensitive AND accepts both
    # separators, so normalize the stored f.path to forward slashes and
    # lower-case both sides to preserve the old Path.is_relative_to
    # behaviour on WindowsPath. On POSIX, do neither: stored paths use
    # the host's literal byte sequence and a literal sibling whose name
    # contains "\" must not be folded into a child of the destination.
    #
    # SQLite's built-in LOWER() only folds ASCII, but Python's str.lower()
    # is Unicode-aware: a stored folder row like 'C:\Älbum\2026' would
    # lower in SQLite to 'c:/Älbum/2026' (Ä stays) while the Python-side
    # destination 'c:\älbum' lowers to 'c:/älbum', so the prefilter would
    # drop the row before the _path_under_root post-filter (which uses
    # Unicode-aware folding via _case_fold_path) ever sees it. Register a
    # Unicode-aware LOWER function on the connection so both sides agree.
    if _WINDOWS:
        sql_functions = [(
            "LOWER_UNICODE", 1,
            lambda s: s.lower() if s is not None else None,
        )]
        path_sql_expr = "LOWER_UNICODE(REPLACE(f.path, '\\', '/'))"
        dest_path_sql_param = dest_path_sql.lower()
        dest_like_prefix_param = dest_like_prefix.lower()
    else:
        sql_functions = []
        path_sql_expr = "f.path"
        dest_path_sql_param = dest_path_sql
        dest_like_prefix_param = dest_like_prefix
    folder_scope = ""
    folder_params = ()
    if dest_path_sql_stripped:
        folder_scope = f"AND ({path_sql_expr} = ? OR {path_sql_expr} LIKE ? ESCAPE '\\')"
        folder_params = (dest_path_sql_param, dest_like_prefix_param)
    return db.imports.destination_identity_rows(
        folder_scope, folder_params, sql_functions,
    )


@dataclass
class _Destination:
    """Where one surviving card file is headed."""

    dest_folder: Path
    dest_file: Path
    slot_key: tuple
    # The suffix the file's same-stem group already took here, if any.
    anchor: int | None
    slot: int = 0


class _IngestRun:
    """One ingest pass over the discovered card files: the duplicate
    partition, folder-planning timestamps, and the per-file copy."""

    def __init__(
        self, db, source_dir, files, destination_dir, folder_template, checker,
        dup_token_folders, *, progress_callback, pause_callback,
    ):
        self.db = db
        self.source_root = Path(source_dir).resolve()
        self.files = files
        self.total = len(files)
        self.destination_dir = destination_dir
        self.folder_template = folder_template
        self.checker = checker
        self.dup_token_folders = dup_token_folders
        self.progress_callback = progress_callback
        self.pause_callback = pause_callback

        self.copied = 0
        self.skipped_duplicate = 0
        self.failed = 0
        # One "<card file>: <reason>" line per file that was not copied, capped
        # at ``_MAX_INGEST_ERRORS``; ``failed`` holds the full count.
        self.errors: list[str] = []
        self.copied_paths = []
        self.duplicate_folders: set[str] = set()
        self.emitted = 0
        self.timestamps = {}

        # Records the destination folder where each identity token actually
        # landed during this batch. Populated only when pass 2 marks an
        # identity as known (successful copy or exact-match destination
        # collision) so an intra-batch duplicate can report the correct
        # post-import scan folder.
        self.batch_dest_folders: dict[tuple, str] = {}

        # Same-stem card files (IMG_0001.CR3 + IMG_0001.JPG) keep one shared
        # stem at the destination: a collision rename of one member alone
        # (IMG_0001_1.CR3 beside IMG_0001.JPG) splits the pair, and the scan
        # would then pair the JPEG with the unrelated RAW that owns the
        # original stem. ``companion_siblings`` groups this batch's files by
        # source folder + stem; ``companion_slots`` records the numeric suffix
        # (0 = original name) each group's first copied member took, keyed by
        # destination folder too.
        # Include EVERY discovered card file, not just survivors. When
        # ``skip_duplicates`` drops one member of a card pair in pass 1 (e.g.
        # the RAW is already cataloged elsewhere while its JPEG is new),
        # iterating over ``to_copy`` alone would make the JPEG look like a
        # singleton and land at the unsuffixed slot, even when the
        # destination folder holds an unrelated same-stem file. Feeding the
        # filtered sibling in lets ``_sibling_blocks_slot`` see that the pair
        # would meet a different file at slot 0 and force a shared suffix.
        self.companion_siblings: dict[tuple, list[Path]] = {}
        for source_file in files:
            self.companion_siblings.setdefault(
                (str(source_file.parent), source_file.stem.casefold()), [],
            ).append(source_file)
        self.companion_slots: dict[tuple, int] = {}

    def report_completed(self, source_file):
        self.emitted += 1
        if self.progress_callback:
            self.progress_callback(self.emitted, self.total, source_file.name)

    def record_failure(self, source_file, exc):
        """Count a card file that was not copied and keep its reason.

        The job result names the file, so the user knows which photos are
        still only on the card before they format it.
        """
        log.warning("Failed to ingest %s: %s", source_file, exc, exc_info=exc)
        self.failed += 1
        if len(self.errors) < _MAX_INGEST_ERRORS:
            self.errors.append(f"{source_file}: {str(exc) or type(exc).__name__}")

    def result(self):
        result = {
            "copied": self.copied,
            "skipped_duplicate": self.skipped_duplicate,
            "failed": self.failed,
            "total": self.total,
            "copied_paths": self.copied_paths,
            "duplicate_folders": sorted(self.duplicate_folders),
            # The job's verdict: one card file left uncopied fails the run.
            "ok": self.failed == 0,
            "errors": self.errors,
        }
        if self.failed > len(self.errors):
            result["errors_total"] = self.failed
        return result

    def partition_duplicates(self):
        """Pass 1: partition into duplicates vs. survivors. The checker's EXIF
        prepass batches header reads across the whole card; only files with
        missing/placeholder metadata (and a plausible size twin) get their
        bytes read for the hash fallback — or every file when verify_by_hash.
        """
        checker = self.checker
        if checker is not None:
            for batch in _metadata_batches(self.files, self.pause_callback):
                checker.prepare(batch)
        to_copy: list[Path] = []
        for source_file in self.files:
            if self.pause_callback:
                self.pause_callback()
            try:
                token = self._verified_match(source_file) if checker is not None else None
            except Exception as e:  # broad: per-file boundary; the duplicate check reads metadata and hashes, and one file must not stop the batch
                self.record_failure(source_file, e)
            else:
                if token is None:
                    to_copy.append(source_file)
                    continue

                self.skipped_duplicate += 1
                # Record every destination folder that holds a copy of
                # this file, not just one. The pipeline uses this set
                # verbatim as restrict_dirs, so if we only report one
                # folder the others never get linked to the active
                # workspace.
                self.duplicate_folders.update(
                    self.dup_token_folders.get(token, ())
                )

            self.report_completed(source_file)
        return to_copy

    def resolve_timestamps(self, to_copy):
        """Pass 2, first half: resolve folder-planning timestamps for
        survivors. In the default metadata mode the checker already resolved
        every file's EXIF time for the duplicate gate — reuse those reads and
        only add the mtime fallback. In verify/no-skip modes, batch the
        EXIF/ExifTool prepass over just the survivors.

        Also resolve timestamps for filtered card siblings that share a stem
        with a survivor. ``_sibling_blocks_slot`` computes each sibling's
        destination folder to decide whether an unrelated same-stem file at
        the survivor's slot would strand the pair; a filtered sibling with
        no timestamp would fall back to ``unsorted`` and be skipped, so we'd
        miss the split when a filtered RAW's JPEG survives (or vice versa)
        and the destination folder holds an unrelated same-stem file.
        """
        checker = self.checker
        to_copy_set = set(to_copy)
        survivor_stems = {
            (str(sf.parent), sf.stem.casefold()) for sf in to_copy
        }
        timestamp_files = list(to_copy)
        for source_file in self.files:
            if source_file in to_copy_set:
                continue
            key = (str(source_file.parent), source_file.stem.casefold())
            if key in survivor_stems:
                timestamp_files.append(source_file)
        self.timestamps = _source_file_timestamps(
            timestamp_files,
            capture_times=(
                {str(f): checker.capture_time(f) for f in timestamp_files}
                if checker is not None and not checker.verify_by_hash
                else None
            ),
            pause_callback=self.pause_callback,
        )

    def copy_survivors(self, to_copy):
        """Pass 2, second half: copy every survivor into its date folder."""
        for source_file in to_copy:
            if self.pause_callback:
                self.pause_callback()
            try:
                self._copy_survivor(source_file)

            except Exception as e:  # broad: per-file boundary; the copy failure is counted and the batch continues
                self.record_failure(source_file, e)

            finally:
                # Includes duplicate skips, while callback failures stay outside
                # the file-operation handler and cannot trigger a second event.
                self.report_completed(source_file)

    def _verified_match(self, source_file):
        """Catalog identities only nominate candidates. Prove a live off-card copy."""
        token = self.checker.match(source_file)
        if token is None or self.checker.recorded(token):
            return token
        kind, value = token
        candidates = self.db.imports.destination_identity_rows(
            "", (), file_hash=value if kind == "hash" else None,
            file_size=value[1] if kind == "key" else None,
        )
        digest = self._source_hash(source_file) if kind == "hash" else None
        verified = set()
        for row in candidates:
            if kind == "key" and stored_metadata_key(
                row["filename"], row["file_size"], row["timestamp"],
            ) != value:
                continue
            path = Path(row["folder_path"]) / row["filename"]
            try:
                if not path.is_file() or self._on_source(source_file, path):
                    continue
                # The metadata-only mode deliberately avoids reading bodies.
                if ((kind == "key" and path.stat().st_size == value[1])
                        or (digest is not None and compute_file_hash(str(path)) == digest)):
                    verified.add(row["folder_path"])
            except OSError:
                continue
        if not verified:
            return None
        self.dup_token_folders[token] = verified.intersection(self.dup_token_folders.get(token, ()))
        return token

    def _on_source(self, source_file, path):
        return Path(path).resolve().is_relative_to(self.source_root) or os.path.samefile(source_file, path)

    def _source_hash(self, source_file):
        return (
            self.checker.content_hash(source_file)
            if self.checker is not None
            else compute_file_hash(str(source_file))
        )

    def _same_bytes(self, source_file, src_size, dest_file, dest_size):
        """``(same_bytes, zero_byte)`` for a regular file already at
        ``dest_file``.

        Zero-byte ↔ zero-byte at the same destination path IS
        the same file (every empty file is bit-identical to
        every other), but zero-byte files carry no duplicate
        identity so the content-match branch below can't
        recognise this collision, and a ``skip_duplicates``
        retry of an interrupted card import would otherwise
        fall through to the numeric-suffix branch and start
        creating ``name_1.ext``, ``name_2.ext`` placeholder
        copies of the same empty file forever. The checker is
        deliberately NOT updated — zero-byte files are kept out
        of the duplicate-identity index everywhere else, and
        this skip mirrors that.
        """
        if self._on_source(source_file, dest_file):
            return False, False
        zero_byte = src_size == 0 and dest_size == 0
        same_bytes = zero_byte
        # Same size could be the same bytes — settle it by exact
        # content, never by metadata (a wrong skip here would
        # silently drop a photo). Different size proves a
        # different file with no reads at all.
        if not zero_byte and src_size == dest_size:
            src_hash = self._source_hash(source_file)
            dest_hash = compute_file_hash(str(dest_file))
            same_bytes = (
                src_hash is not None and src_hash == dest_hash
            )
        return same_bytes, zero_byte

    def _record_landed(self, source_file, dest_folder):
        if self.checker is not None:
            for token in self.checker.record(source_file):
                self.batch_dest_folders[token] = str(dest_folder)

    def _record_adopted(self, source_file, target, slot, zero_byte):
        self.skipped_duplicate += 1
        if not zero_byte:
            self._record_landed(source_file, target.dest_folder)
        self.duplicate_folders.add(str(target.dest_folder))
        self.companion_slots.setdefault(target.slot_key, slot)

    def _sibling_blocks_slot(self, source_file, dest_folder, slot):
        """True if a same-stem sibling bound for ``dest_folder`` would meet a
        different file at ``slot`` and rename away from it, splitting the
        pair. A non-file entry or a size mismatch proves different. A
        same-size regular file is settled by content hash — only exactly
        matching bytes would let the sibling's own collision walk adopt
        (skip) the slot; different bytes would push it to a numeric
        suffix. Any read failure (candidate or sibling) falls back to
        blocking, because keeping the pair together beats a split when
        we cannot prove the sibling would share the slot."""
        stem = source_file.stem
        for sibling in self.companion_siblings.get(
            (str(source_file.parent), stem.casefold()), (),
        ):
            if sibling == source_file:
                continue
            sibling_folder = Path(self.destination_dir) / build_destination_path(
                self.timestamps.get(sibling), self.folder_template, sibling,
            )
            if sibling_folder != dest_folder:
                continue
            name = (sibling.name if slot == 0
                    else f"{stem}_{slot}{sibling.suffix}")
            candidate = dest_folder / name
            if not os.path.lexists(candidate):
                if sidecar_slot_taken(str(candidate)):
                    return True
                continue
            try:
                if not candidate.is_file():
                    return True
                cand_size = candidate.stat().st_size
                sib_size = sibling.stat().st_size
            except OSError:
                return True
            if cand_size != sib_size:
                return True
            if cand_size == 0:
                # Sibling walk treats a zero-byte↔zero-byte collision as
                # a skip (see the src_size == dest_size == 0 branch
                # in ``_same_bytes``), so it does not rename away from this slot.
                continue
            try:
                sib_hash = self._source_hash(sibling)
                cand_hash = compute_file_hash(str(candidate))
            except OSError:
                return True
            if sib_hash is None or cand_hash is None or sib_hash != cand_hash:
                return True
        return False

    def _copy_survivor(self, source_file):
        # Intra-batch dedup: a byte-identical sibling earlier in this
        # batch already landed (or matched an existing destination
        # file). Skip without re-copying. We intentionally defer the
        # checker.record() mark to pass 2 success rather than
        # recording it in pass 1 — if the primary's copy fails (e.g.
        # the destination filename collides with a directory of the
        # same name), the sibling still gets a chance to import the
        # bytes.
        if self.checker is not None:
            token = self._verified_match(source_file)
            if token is not None:
                self.skipped_duplicate += 1
                dest = self.batch_dest_folders.get(token)
                if dest is not None:
                    self.duplicate_folders.add(dest)
                return

        rel_folder = build_destination_path(
            self.timestamps.get(source_file), self.folder_template, source_file
        )
        dest_folder = Path(self.destination_dir) / rel_folder
        dest_folder.mkdir(parents=True, exist_ok=True)

        dest_file = dest_folder / source_file.name
        slot_key = (
            str(source_file.parent), source_file.stem.casefold(),
            str(dest_folder),
        )
        anchor = self.companion_slots.get(slot_key)
        target = _Destination(dest_folder, dest_file, slot_key, anchor)
        needs_suffix = False

        # Handle filename collision (different file, same name).
        #
        # ``exists()`` follows symlinks, so a dangling link at
        # ``dest_file`` reports False and would fall through to a
        # ``copy_via_temp`` promotion whose ``os.link`` and ``O_EXCL``
        # fallback both raise ``FileExistsError`` against the
        # directory entry — the file (and every retry) would fail
        # instead of landing at ``_1``. Split the probe: ``lexists``
        # detects any entry, ``exists`` gates the content-adopt path
        # (only a regular follow-through is comparable), and a
        # lexists-but-not-exists entry advances to the suffix walk
        # the same way the walk itself already does.
        dest_exists = target.dest_file.exists()
        if dest_exists:
            if self._adopt_primary_name(source_file, target):
                return
            # Different file (or a split-making match), same name —
            # add numeric suffix
            needs_suffix = True
        elif os.path.lexists(target.dest_file) or sidecar_slot_taken(str(target.dest_file)):
            # A directory entry sits at the primary name that does
            # not resolve to a follow-through (dangling symlink,
            # link to a non-file, etc.). See the comment above.
            needs_suffix = True
        elif anchor:
            # A same-stem sibling was already renamed to a suffix.
            needs_suffix = True
        elif anchor is None and self._sibling_blocks_slot(
            source_file, dest_folder, 0,
        ):
            # This name is free, but a same-stem sibling would meet a
            # different file at it and be renamed away from us.
            needs_suffix = True

        matched_existing = False
        matched_zero_byte = False
        if needs_suffix:
            matched_existing, matched_zero_byte = self._walk_suffix_slots(
                source_file, target,
            )

        if matched_existing:
            self._record_adopted(
                source_file, target, target.slot, matched_zero_byte,
            )
            return

        copy_via_temp(str(source_file), str(target.dest_file))
        self.companion_slots.setdefault(target.slot_key, target.slot)
        self._record_landed(source_file, dest_folder)
        self.copied_paths.append(str(target.dest_file))
        self.copied += 1

    def _adopt_primary_name(self, source_file, target):
        """Skip ``source_file`` as a duplicate of the file already at its
        primary name when that keeps its same-stem group together. True if
        it was adopted."""
        src_size = source_file.stat().st_size
        dest_size = target.dest_file.stat().st_size
        same_bytes, zero_byte = self._same_bytes(
            source_file, src_size, target.dest_file, dest_size,
        )
        # Adopting the existing file keeps this member at slot 0,
        # which is only valid if its same-stem siblings settle
        # there too: a sibling already placed at a suffix, or one
        # that would meet a different file at slot 0, would
        # otherwise be split from it and the scan could pair this
        # file with the unrelated sibling-named file. In that case
        # copy to the group's shared suffix instead.
        anchor = target.anchor
        if same_bytes and (
            anchor == 0
            or (anchor is None
                and not self._sibling_blocks_slot(
                    source_file, target.dest_folder, 0,
                ))
        ):
            # Exact same file already there
            self._record_adopted(source_file, target, 0, zero_byte)
            return True
        return False

    def _walk_suffix_slots(self, source_file, target):
        """Advance ``target`` to the first usable numeric-suffix slot.

        Returns ``(matched_existing, matched_zero_byte)``: whether the slot
        already holds this file's exact bytes and was adopted instead.
        """
        anchor = target.anchor
        dest_folder = target.dest_folder
        stem = source_file.stem
        suffix = source_file.suffix
        # The sibling's suffix first, then the usual 1, 2, ...
        candidates = itertools.chain(
            [anchor] if anchor else [],
            (n for n in itertools.count(1) if n != anchor),
        )
        src_size = source_file.stat().st_size
        for slot in candidates:
            target.slot = slot
            dest_file = target.dest_file = dest_folder / f"{stem}_{slot}{suffix}"
            if os.path.lexists(dest_file):
                # A same-size same-hash regular file at this slot
                # is already the bytes we would copy. Adopt it
                # (matches the slot-0 branch above) rather than
                # copying a second identical file at slot+1: the
                # anchor case reaches here when the first sibling
                # picked a suffixed slot because ``_sibling_blocks_slot``
                # found this exact match, and the non-anchored
                # case avoids the same duplicate-copy on retry.
                try:
                    if dest_file.is_file():
                        dest_size = dest_file.stat().st_size
                        # Zero-byte ↔ zero-byte is bit-identical
                        # (every empty file is), but zero-byte
                        # files carry no duplicate identity, so
                        # a hash-driven adoption would miss it
                        # and the loop would keep copying empty
                        # placeholders under _2, _3, ... on
                        # every retry. Mirror the slot-0 branch
                        # and adopt without touching the checker.
                        same_bytes, zero_byte = self._same_bytes(
                            source_file, src_size, dest_file, dest_size,
                        )
                        if same_bytes:
                            # Same companion gate as a fresh
                            # copy below: adopting here must not
                            # strand a sibling that would meet a
                            # different file at this suffix.
                            if anchor is None and self._sibling_blocks_slot(
                                source_file, dest_folder, slot,
                            ):
                                continue
                            return True, zero_byte
                except OSError:
                    pass
                continue
            if sidecar_slot_taken(str(dest_file)):
                continue
            if anchor is None and self._sibling_blocks_slot(
                source_file, dest_folder, slot,
            ):
                continue
            break
        return False, False
