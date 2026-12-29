"""Load images from various formats (JPEG, PNG, TIFF, NEF, CR2, ARW, etc.).

Performance notes:
- RAW decode is the bottleneck (~1.0s full, ~0.5s half-size for a 45MP NEF)
- We use half_size=True when the target is ≤ half the sensor resolution (3x faster)
- Full-size decodes demosaic with PPG, not libraw's default AHD: ~1.0s
  instead of ~1.7s, for output that matches to 40-52 dB PSNR
  (see :func:`_postprocess_raw`)
- PIL resize and JPEG encode are negligible (<0.15s)
- libraw (via rawpy) is already C — Rust/numba won't help here
- The libraw inside the rawpy wheel is built without OpenMP, so demosaic is
  single-threaded (measured 1.00x CPU/wall on a 16-core M3 Max). Decoding
  many RAWs in parallel is therefore worth more than optimizing one decode.

RAW strategy:
- Modern cameras embed a full-resolution JPEG in the RAW file (the same image
  the camera would produce in RAW+JPEG mode). For a photo organizer, that's
  both faster to decode and sufficient in quality.
- It also works for RAW variants the installed libraw cannot decode. Published
  rawpy wheels with libraw 0.22 cannot decode Nikon HE/HE* (TicoRAW); desktop
  builds use the official November 2026 LibRaw snapshot for native decoding.
  Source installs can opt in through scripts/build_rawpy_snapshot.py.
- Browsing paths use the JPEG-first strategy: prefer the embedded JPEG whenever
  it meets the requested size, and fall back to it when demosaic-based decode
  raises.
- Edit-quality working copies use RAW_DECODE_PRESERVE_HIGHLIGHTS: demosaic the
  RAW with auto-bright disabled and highlight blending enabled, falling back to
  the embedded JPEG only when libraw cannot decode the file.
- RAW edit renders use RAW_DECODE_LINEAR: full-resolution demosaic to 16-bit
  linear XYZ, then floating-point RGB for the editor. Display JPEGs are created
  only after editing. Sized sources have a bounded, source-versioned RAM cache.
"""

import contextlib
import contextvars
import io
import logging
import os
import stat
import sys
import tempfile
import threading
from collections import OrderedDict
from collections.abc import Iterator
from pathlib import Path
from typing import TYPE_CHECKING, Final, Literal, overload

from file_replace import replace_file
from frame_identity import LegacyFrame, SourceState, frame_identity, source_generation
from PIL import Image, ImageOps

if TYPE_CHECKING:
    from float_image import FloatImage

log = logging.getLogger(__name__)

# The exceptions ``load_image`` swallowed on this thread or task, while a
# ``capture_load_errors`` block is open. ``load_image`` answers ``None`` for
# every failure, so a caller that must tell "the volume stopped answering"
# from "this file is corrupt" reads the cause here.
_LOAD_ERRORS: contextvars.ContextVar[list[BaseException] | None] = (
    contextvars.ContextVar("vireo_load_errors", default=None)
)


@contextlib.contextmanager
def capture_load_errors() -> Iterator[list[BaseException]]:
    """Collect the exceptions ``load_image`` swallows inside the block.

    The yielded list fills in the order the failures happened. Blocks nest:
    an inner block collects only its own failures.
    """
    errors: list[BaseException] = []
    token = _LOAD_ERRORS.set(errors)
    try:
        yield errors
    finally:
        _LOAD_ERRORS.reset(token)


def _note_load_error(exc: BaseException) -> None:
    errors = _LOAD_ERRORS.get()
    if errors is not None:
        errors.append(exc)


class ScanCancelled(RuntimeError):
    """Raised when a directory walker's ``cancel_check`` callable returns
    truthy. Defined here (not in scanner) so lower-level walkers like
    :func:`safe_scan_walk` can raise cancellation without importing
    scanner and creating a cycle. ``scanner.ScanCancelled`` is an alias
    for this class."""


RAW_EXTENSIONS = {".nef", ".cr2", ".cr3", ".arw", ".raf", ".dng", ".rw2", ".orf"}
IMAGE_EXTENSIONS = {".jpg", ".jpeg", ".png", ".tiff", ".tif", ".bmp", ".webp"}
SUPPORTED_EXTENSIONS = IMAGE_EXTENSIONS | RAW_EXTENSIONS
# Final, so each is its literal type and load_image's overloads can tell
# the one mode that returns a FloatImage from the rest.
RAW_DECODE_JPEG_FIRST: Final = "jpeg_first"
RAW_DECODE_CAMERA_RENDERED: Final = "camera_rendered"
RAW_DECODE_ALIGNED: Final = "aligned_camera_rendered"
RAW_DECODE_PRESERVE_HIGHLIGHTS: Final = "preserve_highlights"
RAW_DECODE_LINEAR: Final = "linear"

# An embedded JPEG whose two axes both reach this share of the sensor's
# active area is the camera's full output: many cameras omit a narrow border
# (8256x5504 against 8288x5520), so an exact match would reject them.
NEAR_FULL_PREVIEW: Final = 0.99
_RAW_DECODE_MODES = {
    RAW_DECODE_JPEG_FIRST,
    RAW_DECODE_CAMERA_RENDERED,
    RAW_DECODE_ALIGNED,
    RAW_DECODE_PRESERVE_HIGHLIGHTS,
    RAW_DECODE_LINEAR,
}

# Sized editor sources only. Cache decoded radiance, never recipe output.
# Every reader gets its own image object; geometry/tone rendering must not
# modify another request's source.
#
# The newest decode is kept even when it alone exceeds the budget: the
# editor's zoomed-in views decode a D850 at up to ~550 MB, and without that
# entry every slider move at that zoom re-decodes the RAW (seconds, or tens of
# seconds from a busy network volume). Older entries are evicted first, so
# resident memory stays at max(budget, one decode). Decodes above
# _LINEAR_CACHE_MAX_ENTRY_BYTES (a 100 MP medium-format native frame) are
# never cached.
_LINEAR_CACHE_BYTES = 128 * 1024 * 1024
_LINEAR_CACHE_MAX_ENTRY_BYTES = 1024 * 1024 * 1024
_linear_cache = OrderedDict()
_linear_cache_lock = threading.Lock()
# Decodes in progress, by cache key. The editor fires a preview per slider
# pause; requests that miss the cache while the same decode is running wait
# for it instead of starting their own, which would multiply the RAW read and
# demosaic by the number of pauses.
_linear_inflight = {}


class _LinearDecodeFlight:
    def __init__(self):
        self.done = threading.Event()
        self.image = None
        # Set when the decode (or the followers' snapshot) raised. Followers
        # re-raise it, as concurrent.futures waiters do, rather than retrying:
        # a retry from N parked followers would run N more decodes one after
        # another, each likely to fail the same way. load_image turns it into
        # a logged None per request, and the editor's next slider move asks
        # again.
        self.error = None
        # Followers parked on this decode; only read or changed under
        # _linear_cache_lock.
        self.waiters = 0


def _load_linear_cached(path, max_size):
    if not max_size or max_size <= 0:
        return _load_raw_with_retry(path, max_size, raw_decode=RAW_DECODE_LINEAR)
    stat = path.stat()
    key = (str(path.resolve()), stat.st_mtime_ns, stat.st_size, max_size)
    while True:
        with _linear_cache_lock:
            cached = _linear_cache.get(key)
            if cached is not None:
                _linear_cache.move_to_end(key)
            else:
                flight = _linear_inflight.get(key)
                leader = flight is None
                if leader:
                    flight = _linear_inflight[key] = _LinearDecodeFlight()
                else:
                    flight.waiters += 1
        if cached is not None:
            # Copy outside the lock: cached entries are never mutated, and a
            # native-size copy takes long enough to stall other readers.
            return cached.copy()
        if leader:
            break
        flight.done.wait()
        if flight.error is not None:
            raise flight.error
        return None if flight.image is None else flight.image.copy()
    image = None
    try:
        image = _decode_linear_sized(path, max_size)
        if _linear_cacheable(image):
            # ``image`` goes to this caller, who may mutate it; the cache and
            # any followers read this copy.
            flight.image = image.copy()
            _store_linear_cache(key, flight.image)
    except BaseException as exc:
        flight.error = exc
        raise
    finally:
        try:
            with _linear_cache_lock:
                snapshot_needed = (
                    flight.error is None and image is not None
                    and flight.image is None and flight.waiters
                )
                if not snapshot_needed:
                    # Close lone uncacheable results immediately: a later
                    # reader cannot share a source already owned by its caller.
                    _linear_inflight.pop(key, None)
            if snapshot_needed:
                # Keep the flight discoverable during this potentially large
                # copy so later readers park on the same independent snapshot.
                flight.image = image.copy()
        except BaseException as exc:
            flight.error = exc
            raise
        finally:
            with _linear_cache_lock:
                # A lone result may already have closed its flight and a new
                # request may now own the key. Never remove that newer flight.
                if _linear_inflight.get(key) is flight:
                    _linear_inflight.pop(key)
                flight.done.set()
    return image


def _decode_linear_sized(path, max_size):
    image = _load_raw_with_retry(path, max_size, raw_decode=RAW_DECODE_LINEAR)
    if image is None:
        return None
    if max(image.size) > max_size:
        image.thumbnail((max_size, max_size), Image.Resampling.LANCZOS)
    return image


def _linear_cacheable(image):
    # Never cache a JPEG fallback as though the RAW decoded successfully.
    try:
        from .float_image import FloatImage
    except ImportError:
        from float_image import FloatImage
    return (
        isinstance(image, FloatImage)
        and image.pixels.nbytes <= _LINEAR_CACHE_MAX_ENTRY_BYTES
    )


def _store_linear_cache(key, image):
    with _linear_cache_lock:
        _linear_cache[key] = image
        _linear_cache.move_to_end(key)
        while len(_linear_cache) > 1 and sum(
            item.pixels.nbytes for item in _linear_cache.values()
        ) > _LINEAR_CACHE_BYTES:
            _linear_cache.popitem(last=False)

# macOS "package" directories that hold OTHER apps' managed data. Walking
# into them triggers Sequoia's "<app> would like to access data from other
# apps" (kTCCServiceSystemPolicyAppData) consent prompt — and because such a
# bundle holds thousands of files, the prompt reappears on every file the
# walk touches, so clicking Allow never makes it stop. The contents are also
# app-managed derivatives or media-library internals we'd never want to ingest.
# Any directory walker
# that traverses user-chosen roots (~/Pictures by default contains
# "Photos Library.photoslibrary"; ~/Music can contain
# "Music Library.musiclibrary") must prune these. Matched case-insensitively.
_EXCLUDED_DIR_SUFFIXES = (
    ".photoslibrary",          # Apple Photos
    ".musiclibrary",           # Apple Music
    ".photolibrary",           # legacy iPhoto / older Photos
    ".migratedphotolibrary",
    ".aplibrary",              # Aperture
    ".migratedaplibrary",
)
_EXCLUDED_DIR_NAMES = frozenset({"photo booth library"})


IMPORT_STAGE_PREFIX = ".vireo-import-"
"""Name prefix of a remote import's staging folder on the NAS."""

IMPORT_STAGE_MARKER = ".vireo-stage"
IMPORT_STAGE_MAGIC = "vireo-import-stage\n"


def is_import_stage_dir(path):
    """True when ``path`` is a staging folder a remote import created.

    A stage left by a cancelled or crashed import holds complete photos
    under their real names; a scan or the new-images walk that descended
    into it would catalog them a second time. Only a folder whose marker
    file is a regular file starting with ``IMPORT_STAGE_MAGIC`` counts, so
    a user folder that merely shares the name prefix stays visible.
    """
    marker = os.path.join(path, IMPORT_STAGE_MARKER)
    try:
        if not stat.S_ISREG(os.lstat(marker).st_mode):
            return False
        with open(marker, encoding="utf-8", errors="replace") as f:
            return f.read(len(IMPORT_STAGE_MAGIC)) == IMPORT_STAGE_MAGIC
    except OSError:
        return False


def is_excluded_scan_dir(name):
    """Return True if a directory basename is an other-app data bundle that
    directory walkers must not descend into (see _EXCLUDED_DIR_* above)."""
    lower = name.lower()
    return lower in _EXCLUDED_DIR_NAMES or lower.endswith(_EXCLUDED_DIR_SUFFIXES)


def is_excluded_scan_path(path):
    """Return True if *path* is, or sits inside, an excluded bundle.

    Used as the root-level guard for every walker that accepts a
    user-chosen path. A leaf-only check is insufficient: a user can
    select a child of the bundle directly (e.g.
    ``~/Pictures/Photos Library.photoslibrary/originals``), and stale
    folder rows can carry the same shape. Either way, opening it still
    trips the macOS TCC
    "access data from other apps" prompt — so we reject the whole
    subtree, not just the bundle root.

    Also follows symlinks textually. A user-selected root may be a
    symlink whose literal path components don't name the bundle (e.g.
    ``~/PhotoLib -> Photos Library.photoslibrary``); ``Path.is_dir()``
    and ``os.walk()`` would follow the link into the protected bundle
    regardless, so the walkers must reject these before any stat that
    follows the link.

    We do NOT use ``os.path.realpath`` for that resolution. ``realpath``
    walks the resolved chain by ``lstat``-ing every component along the
    way — including the bundle target itself once a link points at it —
    and the very reason this guard exists is to avoid any stat that
    reaches into the protected bundle. Instead we walk the path one
    component at a time, using ``os.path.islink`` (which ``lstat``s only
    the link node — these live outside the bundle when the user picked
    an alias like ``~/PhotoLibAlias``) and ``os.readlink`` (purely
    textual — reads just the link's stored target string). Neither call
    stats anything below a resolved link, so even a directly selected
    alias like ``~/PhotoLibAlias -> Photos Library.photoslibrary``
    never reaches into the protected bundle.

    Non-path inputs (e.g. JSON primitives like ``123`` or ``True`` that
    sneak through ``body.get("root")`` before the route's directory check)
    are treated as "not excluded" rather than raising. ``Path(int)`` raises
    ``TypeError``; without this guard the route would return 500 instead of
    the 400 the subsequent ``os.path.isdir`` check produces.
    """
    try:
        p = Path(path)
    except TypeError:
        return False
    if any(is_excluded_scan_dir(part) for part in p.parts):
        return True
    parts = p.parts
    if not parts:
        return False
    # Walk component by component. Each iteration appends one literal
    # part of the original path, then follows any symlink chain from the
    # accumulated location purely textually. If a chain target's
    # components name an excluded bundle, we stop immediately — so for
    # ``~/Aliases/MyLib/originals`` (MyLib → bundle), we detect the
    # bundle while processing ``MyLib`` and never construct or stat
    # ``MyLib/originals`` against the resolved target.
    current = parts[0]
    for i, part in enumerate(parts):
        if i > 0:
            current = os.path.join(current, part)
        resolved = _follow_symlink_chain_textually(current)
        if resolved is None:
            return True
        current = resolved
    return False


def _follow_symlink_chain_textually(path_str, max_depth=40):
    """Follow the symlink chain starting at *path_str* using only
    ``os.path.islink`` + ``os.readlink``. Returns the chain's terminal
    path (or *path_str* unchanged when nothing is a link) — or ``None``
    if any link in the chain points at or into an excluded bundle.

    ``os.path.islink`` ``lstat``s the link node itself, never the
    resolved target; ``os.readlink`` only reads the link's stored
    target bytes. Together they never stat anything under a resolved
    link, which is what lets this helper classify
    ``~/PhotoLibAlias -> Photos Library.photoslibrary`` without
    reaching into the protected bundle.
    """
    current = path_str
    visited = set()
    for _ in range(max_depth):
        if current in visited:
            return current
        visited.add(current)
        try:
            if not os.path.islink(current):
                return current
            target = os.readlink(current)
        except OSError:
            return current
        if not os.path.isabs(target):
            target = os.path.join(os.path.dirname(current), target)
        target = os.path.normpath(target)
        if any(is_excluded_scan_dir(part) for part in Path(target).parts):
            return None
        current = target
    # Depth cap reached without terminating in a non-link. Fail closed:
    # the caller treats ``None`` as "excluded", so a chain longer than
    # ``max_depth`` that might still resolve into a protected bundle never
    # gets allowed past the guard.
    return None


def prune_scan_dirs(dirnames):
    """Mutate an ``os.walk`` *dirnames* list in place, removing excluded
    bundles so the walk never recurses into them. Returns the removed names
    (useful for logging what was skipped).

    Note: by the time this runs, ``os.walk`` has already called
    ``DirEntry.is_dir()`` on every child to populate ``dirnames`` — and that
    call follows symlinks, so a child like ``LibraryAlias ->
    Photos Library.photoslibrary`` is stat'ed against the bundle target
    *before* pruning. Use :func:`safe_scan_walk` for user-chosen roots so
    the symlink target is never stat-followed.
    """
    removed = [d for d in dirnames if is_excluded_scan_dir(d)]
    if removed:
        dirnames[:] = [d for d in dirnames if d not in removed]
    return removed


def _symlink_target_is_excluded(entry):
    """Return True if *entry* is a symlink whose target sits in (or whose
    symlink chain reaches) an excluded bundle. Uses ``os.readlink`` /
    ``os.path.islink`` only — never a stat that follows the link — so a
    link pointing into a protected bundle is classified without statting
    the bundle target.

    Two shapes are caught, neither matched by a basename-only check:

    1. A file-named link whose target path names an excluded bundle
       directly, e.g.
       ``IMG.jpg -> ../Photos Library.photoslibrary/originals/IMG.jpg`` —
       the immediate target's parts include the bundle suffix.
    2. A chained link whose immediate target is a *plain* path that
       itself contains, or resolves through, another link into the
       bundle, e.g. ``LibraryAlias -> MidAlias`` where
       ``MidAlias -> Photos Library.photoslibrary`` (or a file-named
       variant ``IMG.jpg -> MidAlias/originals/IMG.jpg``). Without
       chasing the chain, the immediate target ``MidAlias`` looks
       benign, but ``os.path.isfile`` / ``Path.is_file`` would follow
       both hops and re-trip the macOS TCC prompt.

    The chain is followed via :func:`is_excluded_scan_path`, which walks
    components one at a time using textual ``islink``+``readlink``. That
    component-by-component walk keeps each ``lstat`` confined to the
    link node — it never resolves an intermediate link far enough to
    touch the protected bundle.

    Relative targets are joined against the link's parent and
    normalized (still purely textual — ``os.path.normpath`` does not
    stat) so ``..`` segments resolve before classification.
    """
    try:
        if not entry.is_symlink():
            return False
    except OSError:
        return False
    try:
        target = os.readlink(entry.path)
    except OSError:
        return False
    if not target:
        return False
    if not os.path.isabs(target):
        target = os.path.join(os.path.dirname(entry.path), target)
    target = os.path.normpath(target)
    return is_excluded_scan_path(target)


def safe_iter_dir(top, onerror=None):
    """Yield ``Path`` objects for direct children of *top*, skipping
    excluded bundles by name and symlinks whose target sits inside one.

    Use this instead of ``Path.iterdir()`` (or ``os.scandir``) in
    non-recursive walks where the caller will then call ``Path.is_file()``
    / ``Path.suffix`` / ``stat()`` on each entry. Those calls follow
    symlinks, so a child like ``LibraryAlias -> Photos
    Library.photoslibrary`` — or a direct bundle child ``Photos
    Library.photoslibrary`` itself — would stat the bundle target and
    re-trip the macOS "access data from other apps" TCC prompt this
    guard exists to avoid, even though the caller's extension/name
    filter would have rejected the entry afterwards.

    Classification uses ``DirEntry.is_dir(follow_symlinks=False)`` and
    ``os.readlink`` (purely textual) — never a stat that follows a link
    into a protected bundle.
    """
    try:
        scandir_it = os.scandir(top)
    except OSError as exc:
        if onerror is not None:
            onerror(exc)
        return
    skipped = []
    seen = set()
    with scandir_it:
        for entry in scandir_it:
            if entry.name in seen:
                continue
            seen.add(entry.name)
            if is_excluded_scan_dir(entry.name):
                skipped.append(entry.name)
                continue
            if _symlink_target_is_excluded(entry):
                skipped.append(entry.name)
                continue
            yield Path(entry.path)
    if skipped:
        log.info(
            "Skipping other-app data bundle(s) under %s: %s",
            top, ", ".join(skipped),
        )


def _open_walk_listing(top, onerror, listing_pass):
    """Open ``top`` for :func:`safe_scan_walk`, replaying a cached listing.

    Returns ``(scandir_it, entries_it, listing_token, cached_listing)``, or
    ``None`` after reporting an error through ``onerror``.
    """
    listing_token = cached_listing = None
    if listing_pass is not None:
        try:
            listing_token, cached_listing = listing_pass.begin(top)
        except OSError as exc:
            if onerror is not None:
                onerror(exc)
            return None
    if cached_listing is not None:
        scandir_it = contextlib.nullcontext()
        entries_it = cached_listing.entries(top)
    else:
        try:
            scandir_it = os.scandir(top)
        except OSError as exc:
            if listing_pass is not None:
                listing_pass.failed()
            if onerror is not None:
                onerror(exc)
            return None
        entries_it = scandir_it
    return scandir_it, entries_it, listing_token, cached_listing


def _read_walk_entries(
    scandir_it, entries_it, record, *, onerror, cancel_check,
    on_scandir_batch, on_entry,
):
    """Classify one directory's entries for :func:`safe_scan_walk`.

    Returns ``(dirs, nondirs, skipped, record_complete)``; appends each raw
    entry to ``record`` when it is not ``None``. An ``OSError`` raised while
    iterating propagates to the caller.
    """
    record_complete = True
    dirs = []
    nondirs = []
    skipped = []
    seen = set()
    with scandir_it:
        for i, entry in enumerate(entries_it):
            if on_entry is not None:
                on_entry()
            # Poll cancellation while we're still filling the buffer.
            # A directory with millions of entries would otherwise finish
            # the whole ``scandir`` loop before yielding, leaving pause
            # and cancel stuck for the full enumeration. 256 is small
            # enough that a big-mount stat batch still gets checked
            # promptly, cheap enough that the check adds no measurable
            # overhead to normal folders.
            if i and (i & 0xFF) == 0:
                if cancel_check is not None and cancel_check():
                    raise ScanCancelled("directory walk cancelled")
                # Same checkpoint fires a heartbeat: the outer per-yield
                # progress loop can't advance while this scandir call is
                # still buffering, so a single huge directory would look
                # stalled to the Jobs UI without this.
                if on_scandir_batch is not None:
                    on_scandir_batch()
            name = entry.name
            if name in seen:
                continue
            seen.add(name)
            if record is not None:
                try:
                    record.append((
                        name,
                        entry.is_dir(follow_symlinks=False),
                        entry.is_symlink(),
                    ))
                except OSError:
                    record_complete = False
            # Name-based exclusion catches direct bundle entries
            # (``Photos Library.photoslibrary``) without any stat.
            if is_excluded_scan_dir(name):
                skipped.append(name)
                continue
            # Symlink whose target names an excluded bundle. os.readlink
            # is textual and never follows the link, so this is safe even
            # when the target is a protected macOS bundle.
            if _symlink_target_is_excluded(entry):
                skipped.append(name)
                continue
            try:
                entry_is_dir = entry.is_dir(follow_symlinks=False)
            except OSError as exc:
                if onerror is not None:
                    onerror(exc)
                entry_is_dir = False
            if entry_is_dir:
                if name.startswith(IMPORT_STAGE_PREFIX) and is_import_stage_dir(
                        getattr(entry, "path", "")):
                    continue
                dirs.append(name)
            else:
                nondirs.append(name)
    return dirs, nondirs, skipped, record_complete


def safe_scan_walk(top, onerror=None, cancel_check=None, on_scandir_batch=None,
                   on_entry=None, listing_pass=None):
    """Yield ``(dirpath, dirnames, filenames)`` like ``os.walk(top,
    followlinks=False)``, but never stat-following a symlinked excluded
    bundle.

    The stock ``os.walk`` classifies each child by calling
    ``DirEntry.is_dir()``, which follows symlinks. If a user-chosen root
    contains ``LibraryAlias -> Photos Library.photoslibrary``, that
    classification stat alone reaches into the protected bundle and
    re-trips the macOS "access data from other apps" TCC prompt — even
    though the subsequent :func:`prune_scan_dirs` would remove the entry
    from recursion. We need to detect symlinks pointing at excluded
    bundles *before* any stat that follows them; ``os.readlink`` is the
    only call here that touches a symlink, and it returns the literal
    target string without resolving it.

    Direct-name exclusion (``is_excluded_scan_dir``) is also applied
    here, so callers don't need a separate ``prune_scan_dirs`` step on
    ``dirnames``. Classification uses ``follow_symlinks=False``, matching
    ``os.walk(followlinks=False)``'s recursion behaviour — symlinks to
    non-excluded directories are surfaced in ``filenames`` (not
    ``dirnames``) and never recursed into. Callers that already filter
    ``filenames`` with ``os.path.isfile`` (which returns False for
    directories, including symlinked dirs) discard those entries
    automatically.

    ``cancel_check`` is polled at the start of each visited directory and
    again every ~256 scandir entries within a directory. A single
    extremely large directory (a media dump with 1M+ files) can otherwise
    keep this loop consuming the whole ``os.scandir`` iterator before
    yielding, so a caller that only checks between yields cannot pause
    or cancel until the enumeration finishes. When the check returns
    truthy the walker raises :class:`ScanCancelled` from the current
    ``next()``; callers do not need a separate per-yield poll for that
    case.

    ``on_entry`` is invoked (with no arguments) for *every* directory entry
    received — a cheap liveness heartbeat for watchdogs that must tell a
    slow-but-streaming network listing apart from one that is wedged.

    ``on_scandir_batch`` is invoked (with no arguments) at the same
    per-256-entry checkpoint. The Jobs UI's discovery heartbeat piggybacks
    on the outer per-yield loop, which cannot advance while the walker is
    still filling one directory's buffer; without this hook a single very
    large directory would appear stalled after the initial discovery event
    until the whole enumeration finishes.

    ``listing_pass`` (a :class:`dir_listing_cache.ListingPass`) makes the walk
    ``stat`` each directory first and replay the listing it recorded last
    time when the directory is unchanged, reading from disk only the
    directories that changed. Replayed entries go through the same filters
    as fresh ones, so exclusions and symlink targets are still judged live.
    """
    if cancel_check is not None and cancel_check():
        raise ScanCancelled("directory walk cancelled")
    opened = _open_walk_listing(top, onerror, listing_pass)
    if opened is None:
        return
    scandir_it, entries_it, listing_token, cached_listing = opened
    # Raw entries of a fresh read, recorded for the next pass. A read with
    # any per-entry error is not recorded, so it is read again next time.
    record = [] if listing_pass is not None and cached_listing is None else None
    try:
        dirs, nondirs, skipped, record_complete = _read_walk_entries(
            scandir_it, entries_it, record, onerror=onerror,
            cancel_check=cancel_check, on_scandir_batch=on_scandir_batch,
            on_entry=on_entry,
        )
    except OSError as exc:
        # Mirror ``os.walk``: an error raised *while iterating* (not just
        # when opening) is reported and the directory is abandoned. macOS
        # raises ``ENOTCONN`` from the iterator when an SMB share drops
        # mid-walk; without this the whole walk died with a traceback.
        if record is not None:
            listing_pass.failed()
        if onerror is not None:
            onerror(exc)
        return
    if record is not None:
        if record_complete:
            listing_pass.finish(top, listing_token, record)
        else:
            listing_pass.failed()
    if skipped:
        log.info(
            "Skipping other-app data bundle(s) under %s: %s",
            top, ", ".join(skipped),
        )
    yield top, dirs, nondirs
    for subdir in dirs:
        yield from safe_scan_walk(
            os.path.join(top, subdir), onerror=onerror, cancel_check=cancel_check,
            on_scandir_batch=on_scandir_batch, on_entry=on_entry,
            listing_pass=listing_pass,
        )


@overload
def load_image(
    file_path: str | os.PathLike[str], max_size: int | None = ...,
    raw_decode: Literal["jpeg_first", "camera_rendered", "aligned_camera_rendered", "preserve_highlights"] = ...,
    *, track_frame: bool = ...,
) -> Image.Image | None: ...


@overload
def load_image(
    file_path: str | os.PathLike[str], max_size: int | None = ..., raw_decode: str = ...,
) -> Image.Image | FloatImage | None: ...


@overload
def load_image(
    file_path: str | os.PathLike[str], max_size: int | None = ..., raw_decode: str = ...,
    *, track_frame: bool,
) -> Image.Image | FloatImage | None: ...


def load_image(file_path, max_size: int | None = 1024, raw_decode=RAW_DECODE_JPEG_FIRST, *, track_frame=False):
    """Load an image file, resized to max_size (Pillow or a float RAW buffer).

    Supports JPEG, PNG, TIFF, and RAW formats (NEF, CR2, ARW, etc.).
    For RAW files, ``raw_decode`` controls whether browsing gets the fast
    JPEG-first path or edit-quality renders demosaic the RAW with highlight
    preservation settings before falling back to an embedded JPEG.
    Returns None if the file cannot be loaded.

    For RAW files we retry once on transient libraw I/O errors. NAS volumes
    occasionally fail mid-read under burst access (4 concurrent thumbnail
    requests is enough to trip a slow share), and a single retry typically
    succeeds — much cheaper than asking the user to refresh and recover
    from a cached 404.

    Args:
        file_path: Path to the image file
        max_size: Maximum dimension (longest side). None or 0 for full resolution.
        track_frame: Record the decoded frame identity before resizing for a working copy.
        raw_decode: RAW_DECODE_JPEG_FIRST (default),
            RAW_DECODE_CAMERA_RENDERED, RAW_DECODE_ALIGNED (analysis without
            a rejected-preview fallback), RAW_DECODE_PRESERVE_HIGHLIGHTS,
            or RAW_DECODE_LINEAR (float32 scene-linear RGB for editing).

    Returns:
        PIL.Image.Image, FloatImage (linear RAW mode), or None
    """
    path = Path(file_path)
    ext = path.suffix.lower()

    if ext not in SUPPORTED_EXTENSIONS:
        return None
    if raw_decode not in _RAW_DECODE_MODES:
        raise ValueError(f"raw_decode must be one of: {', '.join(sorted(_RAW_DECODE_MODES))}")

    try:
        from analysis_moves import decode_path, earlier
        aligned_state = aligned_source_state(path) if track_frame or raw_decode == RAW_DECODE_ALIGNED else None
        original = path
        path = decode_path(path, aligned_state)
        if ext in RAW_EXTENSIONS:
            img = (
                _load_linear_cached(path, max_size)
                if raw_decode == RAW_DECODE_LINEAR
                else _load_raw_with_retry(path, max_size, raw_decode=raw_decode)
            )
            if getattr(img, "encoding", None) == "linear":
                # Only local edits need to recover the embedded mask frame.
                img.info["vireo_linear_source"] = str(path)
        else:
            with Image.open(str(path)) as opened:
                img = ImageOps.exif_transpose(opened)
                if img.mode.startswith("I;16") or (img.mode == "I" and ext == ".png"):
                    import numpy as np

                    values = np.asarray(img, dtype=np.float64)
                    img = Image.fromarray(np.clip(np.rint(values / 257.0), 0, 255).astype("uint8"))
                profile = opened.info.get("icc_profile")
                if profile:
                    from PIL import ImageCms

                    try:
                        img = ImageCms.profileToProfile(
                            img, ImageCms.ImageCmsProfile(io.BytesIO(profile)),
                            ImageCms.createProfile("sRGB"), outputMode="RGB",
                        )
                    except (OSError, ValueError, ImageCms.PyCMSError):
                        log.warning("Could not convert color profile for %s", file_path)
                img = img.convert("RGB")

        if img is None:
            return None

        if aligned_state is not None:
            img.info["vireo_source_generation"] = source_generation(aligned_state)
            img.info["vireo_native_size"] = img.size
            img.info["vireo_subject_frame_id"] = aligned_frame_identity(original, img, aligned_state)
            img.info["vireo_legacy_frame"] = LegacyFrame(
                aligned_state, RAW_DECODE_ALIGNED, img.info.get("vireo_aligned_rendition", "image"), img.size,
                earlier(aligned_state),
            )
        if max_size and max_size > 0 and max(img.size) > max_size:
            img.thumbnail((max_size, max_size), Image.LANCZOS)

        return img
    except Exception as e:  # broad: decoders raise a wide set on bad files; callers treat None as unreadable
        log.warning("Failed to load image: %s — %s", file_path, e, exc_info=True)
        _note_load_error(e)
        return None


def aligned_source_state(path):
    """Bind a frame to the original file generation, without exposing its path."""
    stat = os.stat(path)
    return SourceState(
        os.path.realpath(path), stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns,
    )


def aligned_frame_identity(path, image, before):
    """Identify the unscaled actual rendition, independent of preview size."""
    if aligned_source_state(path) != before:
        raise OSError("Original changed while its subject frame was decoded")
    basis = image.info.get("vireo_aligned_rendition", "image")
    return frame_identity(before, RAW_DECODE_ALIGNED, basis, image.size)


def _load_raw_with_retry(path, max_size, raw_decode=RAW_DECODE_JPEG_FIRST):
    """Wrap _load_raw with a single retry on transient libraw I/O errors.

    Only retries on LibRawIOError — other libraw errors (UnsupportedFormat,
    DataError) are deterministic for a given file and won't recover. The
    retry is sequential (no backoff) since these failures are usually
    contention-related and resolve immediately.
    """
    from raw_cache import decode_input

    try:
        with decode_input(path) as local:
            return _load_raw(local, max_size, raw_decode=raw_decode)
    except Exception as e:  # broad: anything but a transient LibRawIOError re-raises unchanged
        # Identify libraw I/O errors by class name so we don't have to
        # import rawpy at module scope (it's only present when a RAW
        # actually loads). The class is rawpy._rawpy.LibRawIOError.
        if type(e).__name__ != "LibRawIOError":
            raise
        log.info("Transient libraw I/O error on %s; retrying once", path)
        return _load_raw(path, max_size, raw_decode=raw_decode)


def _load_standard(path, max_size):
    """Load a standard image file (JPEG, PNG, TIFF, etc.) via PIL.

    Opens the file, converts to RGB, and resizes to max_size if needed.
    This is the fast path — no RAW decoding involved.

    Args:
        path: path to the image file
        max_size: maximum dimension (longest side). None or 0 for full resolution.

    Returns:
        PIL.Image.Image or None
    """
    try:
        with Image.open(str(path)) as opened:
            img = ImageOps.exif_transpose(opened)
            img = img.convert("RGB")
        if max_size and max_size > 0 and max(img.size) > max_size:
            img.thumbnail((max_size, max_size), Image.LANCZOS)
        return img
    except Exception as e:  # broad: PIL raises a wide set on bad files; callers treat None as unreadable
        log.warning("Failed to load standard image: %s — %s", path, e, exc_info=True)
        _note_load_error(e)
        return None


def _photo_field(photo, key):
    """``photo[key]``, or ``None`` when the record has no such column.

    Callers pass catalog ``sqlite3.Row``s (``collections.get_photos``) as
    well as dicts. A row has no ``.get`` and raises ``IndexError`` for a
    missing column; a dict raises ``KeyError``.
    """
    try:
        return photo[key]
    except (KeyError, IndexError):
        return None


def subject_box_image_path(photo, vireo_dir, folders):
    """Coordinate analysis uses the original; browsing may still use working copies."""
    return os.path.join(folders.get(photo["folder_id"], ""), photo["filename"])


def get_canonical_image_path(photo, vireo_dir, folders):
    """Return the canonical image path for a photo — the root of the pyramid.

    Preference order:
      1. working copy JPEG (if photo.working_copy_path is set and file exists)
      2. source file (folder.path + '/' + photo.filename)

    If working_copy_path is set but the file is missing, logs a warning and
    falls back to source. Callers should still handle missing source files.

    Args:
        photo: dict with working_copy_path, folder_id, filename
        vireo_dir: path to ~/.vireo/
        folders: {folder_id: folder_path} mapping

    Returns:
        str path (may or may not exist — caller checks)
    """
    wc_rel = _photo_field(photo, "working_copy_path")
    if wc_rel:
        wc_abs = os.path.join(vireo_dir, wc_rel)
        if os.path.exists(wc_abs):
            return wc_abs
        log.warning(
            "Canonical path: working copy missing for photo %s at %s; "
            "falling back to source", _photo_field(photo, "id"), wc_abs,
        )
    folder_path = folders.get(photo["folder_id"], "")
    return os.path.join(folder_path, photo["filename"])


def _record_working_copy_access(wc_path):
    """Stamp a working copy as recently used for quota-eviction ordering.

    Held under ``working_copy_publication_guard`` like every other access
    stamp, so it cannot land between the quota pass's directory scan and
    its unlink.
    """
    from working_copy_access import (
        touch_working_copy_access,
        working_copy_publication_guard,
    )

    with working_copy_publication_guard():
        touch_working_copy_access(wc_path)


def _restore_working_copy_access_time(wc_path, preserved_times_ns):
    """Put a working copy's atime back after an opt-out read decoded it.

    ``_evict_once`` uses ``max(mtime, atime)`` as the recency key.
    ``load_working_image(record_access=False)`` documents that its
    callers (background library traversals like sharpness, classify,
    culling) want to leave that key alone — but PIL's ``open`` on a
    strictatime or default relatime filesystem advances the atime as a
    side effect of the read. Restoring it neutralizes that side effect
    so a batch job that walks every working copy doesn't refresh every
    file's recency and drown out the interactive touches from
    ``touch_working_copy_access``.

    A concurrent publisher's write shows up as an mtime change; skip
    the restore in that case so their write isn't erased and the fresh
    recency their publish carries is preserved. Best effort: this runs
    on a request/job serving pixels, so a failed stat/utime costs only
    eviction-ordering accuracy and must never fail the caller.
    """
    try:
        post_stat = os.stat(wc_path)
    except OSError:
        return
    if post_stat.st_mtime_ns != preserved_times_ns[1]:
        return
    with contextlib.suppress(OSError):
        os.utime(wc_path, ns=preserved_times_ns)


def _load_working_copy_image(wc_path, max_size, record_access):
    """Decode an existing working copy, keeping its eviction recency honest.

    Stamps access when ``record_access``; otherwise restores the atime the
    read may have bumped. Returns ``None`` when the decode failed.
    """
    # Snapshot atime before the decode so a job caller that
    # opted out of recording access does not accidentally
    # advance the eviction key. ``_evict_once`` sorts by
    # ``max(mtime, atime)``; on strictatime mounts (and on
    # relatime once the daily bump condition trips) PIL's
    # ``open`` inside ``_load_standard`` advances ``atime``
    # even when we pass ``record_access=False``. Without a
    # restore, a background library traversal — sharpness,
    # classify, culling — would refresh every copy it walks
    # and flatten the LRU signal the interactive callers
    # rely on. Snapshot before the read so we can put atime
    # back to whatever it was; a concurrent publisher shows
    # up as an mtime change, and we skip the restore in that
    # case so their write isn't erased.
    #
    # Known residual: if an interactive read stamps this same
    # copy between our snapshot and our restore, the restore
    # puts the older value back and that stamp is lost, so a
    # photo the user just viewed can look staler than it is and
    # be evicted early (it regenerates on demand — no data loss).
    # Not worth a third layer of compensation on top of an
    # overload we intend to remove: the fix is to stop deriving
    # recency from stat metadata at all and keep it in a
    # ``working_copy_access(photo_id, accessed_at)`` table, the
    # shape the preview cache already uses. Tracked as a
    # follow-up rather than grown here.
    preserved_times_ns = None
    if not record_access:
        try:
            pre_stat = os.stat(wc_path)
            preserved_times_ns = (
                pre_stat.st_atime_ns, pre_stat.st_mtime_ns,
            )
        except OSError:
            preserved_times_ns = None
    working_image = _load_standard(wc_path, max_size)
    if working_image is not None:
        comment = working_image.info.get("comment", b"")
        if isinstance(comment, bytes) and comment.startswith(b"vireo-frame:"):
            working_image.info["vireo_subject_frame_id"] = comment.removeprefix(b"vireo-frame:").decode("ascii", errors="replace")
        if record_access:
            # Only the touch takes
            # ``working_copy_publication_guard``, so it cannot
            # land between the quota pass's directory scan and
            # its unlink (an identity-skipped file leaves the
            # cache above a lowered quota).
            #
            # The decode deliberately stays outside that guard.
            # It is a process-wide lock that eviction holds
            # across a scandir of the entire cache, so guarding
            # every interactive decode with it would serialize
            # all of the app's image reads against each other
            # and against eviction — the exact stall this work
            # is meant to remove. The residual races are benign:
            # an unlink in the exists/open window falls through
            # to the original source in the caller, and a publisher
            # replacing the path between decode and touch costs
            # one misattributed recency stamp on a file that is
            # being actively used either way.
            _record_working_copy_access(wc_path)
        elif preserved_times_ns is not None:
            _restore_working_copy_access_time(
                wc_path, preserved_times_ns,
            )
        return working_image
    if preserved_times_ns is not None:
        # Even a failed decode may have bumped atime; put it
        # back so eviction doesn't see a cold file as fresh
        # just because we tried to read it.
        _restore_working_copy_access_time(
            wc_path, preserved_times_ns,
        )
    return None


@overload
def load_working_image(
    photo, vireo_dir, max_size: int | None = ..., folders=..., *, return_source: Literal[False] = ...,
    record_access: bool = ...,
) -> Image.Image | None: ...


@overload
def load_working_image(
    photo, vireo_dir, max_size: int | None = ..., folders=..., *, return_source: Literal[True],
    record_access: bool = ...,
) -> tuple[Image.Image | None, str]: ...


def load_working_image(
    photo, vireo_dir, max_size: int | None = 1024, folders=None, *, return_source=False,
    record_access=False,
) -> Image.Image | tuple[Image.Image | None, str] | None:
    """Load a photo's working image — the fast path for all pixel operations.

    Uses the pre-extracted working copy JPEG if available,
    otherwise falls back to loading the original file directly.

    Args:
        photo: photo dict or catalog ``sqlite3.Row`` with working_copy_path,
            folder_id, filename
        vireo_dir: path to ~/.vireo/
        max_size: maximum dimension (longest side). None for full resolution.
        folders: optional {folder_id: path} mapping (required when working_copy_path is NULL)
        record_access: stamp the working copy as recently used when it is
            the source. Opt-in rather than automatic: quota eviction orders
            by recency, and a background job that walks the whole library
            (classification, sharpness, culling) would stamp every copy and
            flatten the signal into noise. Request paths serving a user
            looking at a photo pass True; job callers leave it False.

    Returns:
        PIL.Image.Image or None. When ``return_source=True``, returns an
        ``(image, source_kind)`` pair whose source kind is ``working_copy``
        or ``original``. This lets delayed artifact publishers preserve the
        provenance of the pixels they actually consumed even if the catalog
        row changes afterward.
    """
    def _result(image, source_kind):
        if return_source:
            return image, source_kind
        return image

    working_copy_path = _photo_field(photo, "working_copy_path")
    if working_copy_path:
        wc_path = os.path.join(vireo_dir, working_copy_path)
        if os.path.exists(wc_path):
            working_image = _load_working_copy_image(
                wc_path, max_size, record_access,
            )
            if working_image is not None:
                return _result(working_image, "working_copy")

    # No usable working copy — load original (may be JPEG or RAW). This also
    # closes the exists/open race with quota eviction: a failed working-copy
    # open must not strand direct callers when ``folders`` can resolve the
    # still-available source.
    if folders is None:
        return _result(None, "original")
    folder_path = folders.get(photo["folder_id"], "")
    source_path = os.path.join(folder_path, photo["filename"])
    return _result(load_image(source_path, max_size), "original")


def extract_working_copy(
    source_path,
    output_path,
    max_size=4096,
    quality=92,
    raw_decode=RAW_DECODE_PRESERVE_HIGHLIGHTS,
    publication_guard=None,
    on_publish=None,
):
    """Extract a JPEG working copy from an image file.

    Args:
        source_path: path to source image (RAW or JPEG)
        output_path: where to save the working copy JPEG
        max_size: max dimension (longest side). 0 or None for full resolution.
        quality: JPEG quality (1-95)
        raw_decode: RAW decode strategy. Working copies default to the
            highlight-preserving edit source; display renditions can request
            RAW_DECODE_CAMERA_RENDERED without changing that edit source.
        publication_guard: optional context-manager factory that serializes
            publication to a shared canonical cache path with eviction.
        on_publish: optional callback ``on_publish(output_path)`` invoked
            immediately after the atomic replace, WHILE the publication
            guard is still held. Callers use this to capture the file's
            fingerprint (mtime, inode, size) as part of the atomic publish
            step — a post-return stat would be racy, because another
            publisher can atomically replace the same canonical path in
            the gap between guard release and the caller's next action.
            Exceptions from the callback are swallowed with a warning so
            they cannot fail an otherwise successful publish.

    Returns:
        True on success, False on failure
    """
    img = None
    tmp_path = None
    try:
        img = load_image(
            source_path,
            max_size=max_size or None,
            raw_decode=raw_decode,
            track_frame=True,
        )
        if img is None:
            return False
        output_dir = os.path.dirname(output_path)
        os.makedirs(output_dir, exist_ok=True)
        fd, tmp_path = tempfile.mkstemp(
            prefix=f".{os.path.basename(output_path)}.",
            suffix=".jpg.tmp",
            dir=output_dir,
        )
        os.close(fd)
        frame_id = img.info.get("vireo_subject_frame_id")
        comment = f"vireo-frame:{frame_id}".encode("ascii") if frame_id else b""
        img.save(tmp_path, "JPEG", quality=quality, comment=comment)
        guard = publication_guard() if publication_guard else contextlib.nullcontext()
        with guard:
            replace_file(tmp_path, output_path)
            if on_publish is not None:
                try:
                    on_publish(output_path)
                except Exception:  # broad: a caller's callback must not undo a published working copy
                    log.warning(
                        "extract_working_copy on_publish callback raised for %s",
                        output_path, exc_info=True,
                    )
        tmp_path = None
        return True
    except Exception:  # broad: decoders raise a wide set; extraction reports failure and the caller falls back
        log.warning("Failed to extract working copy from %s", source_path,
                    exc_info=True)
        return False
    finally:
        if tmp_path:
            try:
                os.remove(tmp_path)
            except OSError:
                log.warning(
                    "Could not remove partial working-copy tempfile %s",
                    tmp_path, exc_info=True,
                )
        if img is not None:
            closed = False
            # broad: close and diagnostic failures must not replace the extraction result
            with contextlib.suppress(Exception):
                try:
                    img.close()
                    closed = True
                finally:
                    if not closed and isinstance(sys.exception(), Exception):
                        log.debug("Could not close the decoded image for %s", source_path, exc_info=True)


def _embedded_preview_suffices(raw, embedded, max_size, raw_decode):
    """Whether the camera's embedded JPEG can stand in for a demosaic."""
    # JPEG-first browsing uses the embedded preview when it covers the
    # requested size. Camera-rendered reads require a preview whose two axes
    # are within 1% of the active sensor area, at every requested size; many
    # cameras omit a narrow border (for example 8256x5504 vs 8288x5520).
    # That JPEG is the rendition used by thumbnails and fit-to-window views,
    # so retaining it at 1:1 prevents a visible tone jump. A reduced preview
    # must not switch detail measurements from JPEG to demosaic by size.
    sensor_dims = sorted((raw.sizes.width, raw.sizes.height), reverse=True)
    embedded_dims = sorted(embedded.size, reverse=True) if embedded else None
    embedded_is_near_full = bool(
        embedded_dims
        and sensor_dims[0]
        and sensor_dims[1]
        and embedded_dims[0] >= sensor_dims[0] * NEAR_FULL_PREVIEW
        and embedded_dims[1] >= sensor_dims[1] * NEAR_FULL_PREVIEW
    )
    embedded_covers_request = bool(
        embedded is not None
        and max_size
        and max_size > 0
        and max(embedded.size) >= max_size
    )
    return bool(
        embedded is not None
        and (
            (raw_decode == RAW_DECODE_JPEG_FIRST and embedded_covers_request)
            or (
                raw_decode in (RAW_DECODE_CAMERA_RENDERED, RAW_DECODE_ALIGNED)
                and embedded_is_near_full
            )
        )
    )


def embedded_mask_reference(path, edge):
    """Read only the reduced luminance of an eligible camera JPEG.

    A camera-rendered mask on a RAW without a near-full JPEG is already
    in the sensor frame. Avoid a second sensor decode in that case.
    """
    import rawpy

    try:
        with rawpy.imread(str(path)) as raw:
            thumb = raw.extract_thumb()
            if thumb.format != rawpy.ThumbFormat.JPEG:
                return None
            with Image.open(io.BytesIO(thumb.data)) as image:
                if not _embedded_preview_suffices(raw, image, edge, RAW_DECODE_ALIGNED):
                    return None
                image.draft("L", (edge, edge))
                image.thumbnail((edge, edge), Image.Resampling.LANCZOS)
                return ImageOps.exif_transpose(image).convert("L")
    except (OSError, ValueError, rawpy.LibRawError, rawpy.NotSupportedError):
        log.debug("No camera JPEG available for mask alignment", exc_info=True)
        return None


def _full_camera_output_qualifier(raw, embedded):
    """The log suffix for an embedded JPEG that is the full camera output."""
    # Only claim "full camera output" when the embedded JPEG
    # actually matches the sensor's active dimensions on both
    # axes (e.g. Nikon HE*/TicoRAW). A long-edge-only check
    # would still mislabel cropped/aspect-mismatched previews
    # like 6000×3376 against a 6000×4000 sensor.
    sensor_dims = sorted(
        (raw.sizes.width, raw.sizes.height), reverse=True
    )
    embedded_dims = sorted(embedded.size, reverse=True)
    return (
        ", full camera output"
        if sensor_dims[0]
        and embedded_dims[0] >= sensor_dims[0]
        and embedded_dims[1] >= sensor_dims[1]
        else ""
    )


def _load_raw(path, max_size, raw_decode=RAW_DECODE_JPEG_FIRST):
    """Load a RAW file using the requested decode strategy.

    JPEG-first:
      1. Try the embedded JPEG preview; use it if it's big enough for max_size.
      2. Otherwise demosaic via rawpy.postprocess().
      3. If postprocess raises (e.g. libraw 0.22 can't decode Nikon HE*/TicoRAW),
         fall back to the embedded JPEG even if smaller than max_size.

    Camera-rendered:
      1. Use a near-full embedded JPEG regardless of the requested size.
      2. Otherwise demosaic at full resolution before resizing, falling back to the JPEG only if decode fails.

    Aligned camera-rendered analysis uses the same source selection, but
    never falls back to a rejected preview when the demosaic fails.

    Preserve-highlights:
      1. Demosaic the RAW with auto-bright disabled and highlight blending on.
      2. Fall back to the embedded JPEG only if libraw cannot decode the RAW.
    """
    import rawpy

    with rawpy.imread(str(path)) as raw:
        # Linear editing never uses the camera JPEG unless decoding fails.
        # Defer extracting it so a full-size preview does not occupy another
        # frame buffer alongside the sensor and floating-point image.
        embedded = (
            None if raw_decode == RAW_DECODE_LINEAR else _extract_embedded_jpeg(raw)
        )

        if _embedded_preview_suffices(raw, embedded, max_size, raw_decode):
            embedded.info["vireo_aligned_rendition"] = "embedded-preview"
            return embedded

        # Otherwise demosaic the sensor data, falling back to the embedded
        # JPEG if libraw can't decode this RAW variant.
        try:
            if raw_decode == RAW_DECODE_LINEAR:
                return _postprocess_raw_linear(raw)
            image = _postprocess_raw(
                raw,
                None if raw_decode in (RAW_DECODE_CAMERA_RENDERED, RAW_DECODE_ALIGNED) else max_size,
                preserve_highlights=raw_decode == RAW_DECODE_PRESERVE_HIGHLIGHTS,
            )
            image.info["vireo_aligned_rendition"] = (
                "sensor-preserve-highlights" if raw_decode == RAW_DECODE_PRESERVE_HIGHLIGHTS else "sensor"
            )
            if raw_decode in (RAW_DECODE_CAMERA_RENDERED, RAW_DECODE_ALIGNED) and embedded is not None:
                # Legacy JPEG-first masks at or below this size used the rejected preview.
                image.info["vireo_rejected_preview_edge"] = max(embedded.size)
            return image
        except Exception as e:  # broad: libraw raises undocumented errors; the embedded JPEG is the fallback, else re-raise
            if raw_decode == RAW_DECODE_ALIGNED:
                # Analysis coordinates cannot fall back to a rejected preview crop.
                if embedded is not None:
                    embedded.close()
                raise
            if raw_decode == RAW_DECODE_LINEAR:
                # A failed unpack leaves this LibRaw handle refusing further
                # calls (LibRawOutOfOrderCallError), so extract_thumb() on it
                # would always miss; read the preview from a fresh handle.
                with rawpy.imread(str(path)) as fresh:
                    embedded = _extract_embedded_jpeg(fresh)
            if embedded is not None:
                qualifier = _full_camera_output_qualifier(raw, embedded)
                log.info(
                    "libraw cannot decode %s (%s); using embedded JPEG "
                    "(%dx%d%s)",
                    path, e, embedded.size[0], embedded.size[1], qualifier,
                    exc_info=log.isEnabledFor(logging.DEBUG),
                )
                embedded.info["vireo_aligned_rendition"] = "embedded-preview"
                return embedded
            raise


def _extract_embedded_jpeg(raw):
    """Return the embedded JPEG preview as a PIL Image, or None if unavailable."""
    import rawpy
    try:
        thumb = raw.extract_thumb()
    except Exception:
        # broad: rawpy raises LibRawError subclasses for files without a
        # preview; this runs before decoding, so nothing else may block it.
        log.debug("RAW file has no extractable embedded preview", exc_info=True)
        return None
    if thumb.format != rawpy.ThumbFormat.JPEG:
        return None
    try:
        img = Image.open(io.BytesIO(thumb.data))
        img.load()
        # Apply EXIF orientation so portrait/rotated RAW files are upright.
        # Without this, cameras that record orientation in the EXIF header
        # (which is common in embedded JPEGs) would be returned sideways.
        img = ImageOps.exif_transpose(img)
        return img.convert("RGB")
    except Exception:  # broad: PIL raises a wide set on a corrupt embedded preview
        log.debug("Could not decode the embedded RAW preview", exc_info=True)
        return None


def _is_bayer_sensor(raw):
    """True when this RAW's CFA is a 2x2 Bayer pattern.

    X-Trans sensors expose a 6x6 ``raw_pattern`` and LibRaw remaps the
    PPG enum's quality value to one-pass ``xtrans_interpolate(1)`` rather
    than running PPG; leaving ``demosaic_algorithm`` unset then keeps the
    default three-pass X-Trans path, which is higher-quality than the
    one-pass shortcut. Foveon and monochrome raws expose no pattern at
    all.
    """
    pattern = getattr(raw, "raw_pattern", None)
    if pattern is None:
        return False
    shape = getattr(pattern, "shape", None)
    return shape == (2, 2)


def _postprocess_raw(raw, max_size, preserve_highlights=False):
    """Demosaic raw sensor data into a PIL Image.

    Uses half-size decode when the target fits, which is ~3x faster and still
    produces ~4000x2700 for a 45MP sensor.

    Full-size Bayer decodes use PPG rather than libraw's default AHD: on
    45MP D850 NEFs read from local disk, AHD takes 1.70-1.74s against
    PPG's 1.00-1.03s, so roughly 0.7s of the ~1.1s demosaic disappears.
    Output matches AHD to 40-52 dB PSNR and is indistinguishable at 1:1
    even on demosaic worst cases — dense foliage and blown-highlight
    frond edges. X-Trans (Fujifilm .raf) sensors keep libraw's default
    three-pass demosaic: PPG is Bayer-only and LibRaw would otherwise
    remap the enum to a lower-quality one-pass X-Trans path. Half-size
    decodes bin rather than demosaic, so the algorithm choice doesn't
    reach them.
    """
    import rawpy

    use_half = False
    if max_size and max_size > 0:
        sensor_long = max(raw.sizes.width, raw.sizes.height)
        half_long = sensor_long // 2
        if max_size <= half_long:
            use_half = True
    kwargs = {"half_size": use_half}
    if _is_bayer_sensor(raw):
        kwargs["demosaic_algorithm"] = rawpy.DemosaicAlgorithm.PPG
    if preserve_highlights:
        kwargs.update({
            "use_camera_wb": True,
            "no_auto_bright": True,
            "bright": 1.0,
            "highlight_mode": rawpy.HighlightMode.Blend,
        })
    rgb = raw.postprocess(**kwargs)
    return Image.fromarray(rgb)


def _unclipped_white_balance_gain(raw):
    """Linear factor that restores an unclipped LibRaw decode's brightness.

    Clipping highlights, LibRaw scales the white-balance multipliers so the
    smallest is 1: the least amplified channel's sensor ceiling is output
    white. In every other highlight mode it scales them so the largest is 1,
    which keeps the most amplified channel inside the integer range and
    leaves the whole frame darker by largest/smallest: about one stop in
    daylight (red near 2), more under tungsten (blue above 3). The decode
    reserves its own headroom with ``exp_shift``, so multiplying by this
    ratio loses nothing.

    Call this after ``raw.postprocess``: it reads the multipliers LibRaw
    applied, whichever balance it chose (as-shot, daylight, its own estimate,
    or none for a file whose balance is already in the sensor data), with the
    missing entries already filled in. Reading the as-shot metadata instead
    would brighten a file LibRaw balanced some other way.
    """
    import math

    applied = raw.auto_whitebalance or ()
    multipliers = [
        float(value) for value in applied
        if value > 0 and math.isfinite(value)
    ]
    if not multipliers:
        return 1.0
    return max(multipliers) / min(multipliers)


def _postprocess_raw_linear(raw):
    """Decode an edit source without an 8-bit or gamma-encoded intermediate.

    Reserve two stops in LibRaw's integer pipeline before demosaicing/color
    conversion, then restore that scale in float. Decode to XYZ, whose positive
    primaries avoid clipping out-of-sRGB colors in LibRaw's integer RGB output.
    Convert XYZ to linear sRGB in float, retaining negative and above-white
    channels until the display transform. Saturated sensels are rebuilt toward
    neutral first (highlight_reconstruction); their detail is not recoverable.
    Always demosaic at full resolution: half-size binning makes fine detail
    change between fitted previews and exports. Browsing keeps its fast path.

    The result is scaled so the sensor ceiling of the least amplified channel
    (green, for most cameras) is 1.0, the same brightness a clipped decode
    gives. More amplified channels and rebuilt highlights reach above that, up
    to ``_unclipped_white_balance_gain``.
    """
    import numpy as np
    import rawpy

    try:
        from .float_image import FloatImage
        from .highlight_reconstruction import reconstruct_highlights
    except ImportError:
        from float_image import FloatImage
        from highlight_reconstruction import reconstruct_highlights

    # HighlightMode.Ignore leaves each channel at its own white-balanced
    # ceiling, so a blown area would decode pink. Rebuild the clipped sensels
    # in the mosaic first; LibRaw then carries them through unclipped.
    reconstruct_highlights(raw)
    rgb = raw.postprocess(
        output_bps=16, gamma=(1, 1), output_color=rawpy.ColorSpace.XYZ,
        use_camera_wb=True, no_auto_bright=True, bright=1.0,
        highlight_mode=rawpy.HighlightMode.Ignore, exp_shift=0.25,
        half_size=False,
    )
    xyz_to_rgb = np.array([
        [3.2404542, -1.5371385, -0.4985314],
        [-0.9692660, 1.8760108, 0.0415560],
        [0.0556434, -0.2040259, 1.0572252],
    ], dtype=np.float32)
    # Undo exp_shift's two reserved stops and the unclipped white-balance
    # scale in one multiply.
    scale = np.float32(4.0 * _unclipped_white_balance_gain(raw) / 65535.0)
    # Convert rows in bounded blocks; avoid two full-frame float temporaries.
    pixels = np.empty(rgb.shape, dtype=np.float32)
    rows = max(1, 1_000_000 // max(1, rgb.shape[1]))
    for top in range(0, rgb.shape[0], rows):
        xyz = rgb[top:top + rows].astype(np.float32) * scale
        pixels[top:top + rows] = xyz @ xyz_to_rgb.T
    return FloatImage(pixels)
