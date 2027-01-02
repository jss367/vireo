"""Audit system: detect drift, orphans, untracked files, stray sidecars,
and silent file corruption (bit rot). The camera-clock check lives in
``services.camera_clocks``; its run is recorded and summarized here."""

import logging
import os
from contextlib import suppress

from image_loader import (
    SUPPORTED_EXTENSIONS,
    is_excluded_scan_path,
    safe_scan_walk,
)
from keyword_identity import drop_parent_keywords
from keyword_normalization import keyword_match_key
from services import missing_originals
from sidecar_identity import (
    is_sidecar_name,
    owner_keys,
    sidecar_has_owner,
    sidecar_owner_key,
)
from xmp import read_keyword_snapshot, sidecar_read_problem

log = logging.getLogger(__name__)

# Every check the summary banner aggregates. The banner only shows the
# green "archive intact" light when ALL of these have run and found
# nothing — a check that never ran is reported as unverified, not clean.
# Verify hashes after the Orphans scan (it re-checks existence) but before
# Camera Clocks: baselining a hash changes the clock evidence, so a full pass
# that hashed last would leave its own clock check stale.
AUDIT_CHECKS = ("drift", "orphans", "untracked", "sidecars", "subjects", "integrity", "clocks", "gps")


# What each drift row may be resolved with. A readable sidecar takes either
# direction. A corrupt one can only be replaced: the next Sync to XMP writes a
# fresh sidecar in its place (``SidecarEditor`` starts a new tree over a file
# that does not parse), but there is nothing in it to read -- and only when the
# catalog has keywords for the photo, because ``resolve_drift('use_db')`` queues
# one ``keyword_add`` per current keyword and an empty catalog set queues
# nothing, so the sync never invokes ``SidecarEditor`` and the corrupt file
# stays. One that cannot be opened takes neither: the sync cannot write over it
# and nothing can be read.
DRIFT_RESOLUTIONS = ["use_db", "use_xmp"]
_UNREADABLE_SIDECAR_RESOLUTIONS = {"corrupt": ["use_db"], "unreadable": []}
_UNREADABLE_SIDECAR_ADVICE = {
    "corrupt": (
        "Use DB replaces it with the database's keywords at the next Sync to "
        "XMP. Use XMP cannot apply: there is nothing in it Vireo can read."
    ),
    "unreadable": (
        "Neither resolution can apply until Vireo can open the file. Fix its "
        "permissions or reconnect its drive, then check for drift again."
    ),
}
_CORRUPT_SIDECAR_NO_KEYWORDS_ADVICE = (
    "This photo has no keywords in Vireo, so Use DB would not rewrite the "
    "sidecar. Delete the sidecar file to clear the drift, or add keywords to "
    "the photo first."
)
_UNREADABLE_SIDECAR_ERROR = {
    "corrupt": "it is not valid XMP ({})",
    "unreadable": "it could not be opened ({})",
}


def _unreadable_sidecar_drift(photo, folder_path, db_keywords, problem, detail):
    """The drift row for a sidecar that exists but cannot be read.

    Claims nothing about the sidecar's keywords (``xmp_value`` is None and
    nothing is listed as added or removed): Vireo never saw them.

    A corrupt sidecar normally offers ``use_db`` -- the next Sync to XMP
    rewrites the file from the catalog's keywords. When the catalog has no
    keywords for the photo, ``resolve_drift('use_db')`` would queue nothing
    and the sync would not touch the sidecar, so the row offers no resolution
    and the advice says what to do instead.
    """
    if problem == "corrupt" and not db_keywords:
        resolutions = []
        advice = _CORRUPT_SIDECAR_NO_KEYWORDS_ADVICE
    else:
        resolutions = list(_UNREADABLE_SIDECAR_RESOLUTIONS[problem])
        advice = _UNREADABLE_SIDECAR_ADVICE[problem]
    return {
        "photo_id": photo["id"],
        "filename": photo["filename"],
        "folder_path": folder_path,
        "field": "keywords",
        "db_value": sorted(db_keywords),
        "xmp_value": None,
        "added_in_xmp": [],
        "removed_in_xmp": [],
        "direction": "sidecar_unreadable",
        "xmp_problem": problem,
        "xmp_error": _UNREADABLE_SIDECAR_ERROR[problem].format(detail),
        "advice": advice,
        "resolutions": resolutions,
    }


def _photo_drift(db, photo, folder_path):
    """``photo``'s drift row, or None when its keywords and sidecar agree."""
    base = os.path.splitext(photo["filename"])[0]
    xmp_path = os.path.join(folder_path, base + ".xmp")

    db_keywords = {k["name"] for k in db.photo_keywords.get_for_photo(photo["id"])}

    try:
        os.stat(xmp_path)
    except (FileNotFoundError, NotADirectoryError):
        # No XMP file — if DB has keywords, that's a pending sync
        if not db_keywords:
            return None
        return {
            "photo_id": photo["id"],
            "filename": photo["filename"],
            "folder_path": folder_path,
            "field": "keywords",
            "db_value": sorted(db_keywords),
            "xmp_value": [],
            "added_in_xmp": [],
            "removed_in_xmp": sorted(db_keywords),
            "direction": "db_ahead",
            "resolutions": ["use_db"],
            "xmp_problem": "missing",
            "xmp_error": "the file is missing",
            "advice": "Use DB to queue the catalog keywords for the next sync, or restore the missing sidecar.",
        }
    except OSError as error:
        log.warning("Cannot inspect sidecar during drift check: %s", xmp_path, exc_info=True)
        return _unreadable_sidecar_drift(
            photo, folder_path, db_keywords, "unreadable", error.strerror or str(error),
        )

    snapshot = read_keyword_snapshot(xmp_path)
    if snapshot is None:
        log.warning("Cannot read sidecar during drift check: %s", xmp_path)
        problem = sidecar_read_problem(xmp_path) or (
            "unreadable", "it changed while Vireo was checking it",
        )
        return _unreadable_sidecar_drift(photo, folder_path, db_keywords, *problem)
    # Only names in the sidecar's flat list count, with or without its parents.
    xmp_keywords = snapshot[0] & drop_parent_keywords(db, *snapshot[:2], compared_photo=photo["id"])[0]

    # Use the reader's equivalence rules, including edge quotes, whitespace
    # and ASCII case. Keep original spellings for the Drift table.
    db_by_key = {keyword_match_key(k): k for k in db_keywords}
    xmp_by_key = {keyword_match_key(k): k for k in xmp_keywords}
    xmp_by_key.pop("", None)
    if xmp_by_key.keys() == db_by_key.keys():
        return None
    added_in_xmp = {xmp_by_key[key] for key in xmp_by_key.keys() - db_by_key.keys()}
    removed_in_xmp = {db_by_key[key] for key in db_by_key.keys() - xmp_by_key.keys()}

    # Determine direction
    if added_in_xmp and not removed_in_xmp:
        direction = "xmp_ahead"
    elif removed_in_xmp and not added_in_xmp:
        direction = "db_ahead"
    else:
        direction = "both"

    return {
        "photo_id": photo["id"],
        "filename": photo["filename"],
        "folder_path": folder_path,
        "field": "keywords",
        "db_value": sorted(db_keywords),
        "xmp_value": sorted(xmp_keywords),
        "added_in_xmp": sorted(added_in_xmp),
        "removed_in_xmp": sorted(removed_in_xmp),
        "direction": direction,
        "resolutions": list(DRIFT_RESOLUTIONS),
    }


def check_drift(db, progress=None, *, targeted=False):
    """Find photos where DB and XMP sidecar disagree.

    Checks both directions:
    - XMP modified externally (keywords in XMP not in DB)
    - DB modified by Vireo (keywords in DB not in XMP, pending sync)

    A sidecar that exists but cannot be read is its own row
    (``direction`` ``"sidecar_unreadable"``): it is not in sync, and Vireo
    cannot say which keywords it holds.

    Returns:
        list of {photo_id, filename, folder_path, field, db_value, xmp_value,
                 added_in_xmp, removed_in_xmp, direction, resolutions}, plus
        xmp_problem ("corrupt" | "unreadable"), xmp_error and advice on an
        unreadable sidecar's row. ``resolutions`` lists the directions
        ``resolve_drift`` can apply to the row.
    """
    photos = db.audit.file_rows(targeted=targeted)
    drifts = []

    for i, photo in enumerate(photos):
        if progress:
            progress(i, len(photos), photo["filename"])
        drift = _photo_drift(db, photo, photo["folder_path"])
        if drift is not None:
            drifts.append(drift)

    if progress:
        progress(len(photos), len(photos), "")
    log.info("Drift check: %d discrepancies found", len(drifts))
    return drifts


def drift_for_photo(db, photo_id):
    """One photo's drift row, as ``check_drift`` would list it, or None."""
    photo = db.photos.get(photo_id)
    if photo is None:
        return None
    folder = db.folders.get(photo["folder_id"])
    return _photo_drift(db, photo, folder["path"] if folder else "")


def check_orphans(db, **options):
    """Find DB entries where the file no longer exists on disk.

    Returns:
        list of {photo_id, filename, folder_path}
    """
    orphans = [
        {"photo_id": photo["id"], "filename": photo["filename"],
         "folder_path": photo["folder_path"]}
        for photo in missing_originals.get_missing_photos(db, **options)
    ]

    log.info("Orphan check: %d orphaned entries found", len(orphans))
    return orphans


def check_untracked(db, root_paths, progress=None):
    """Find files on disk not in the database.

    Args:
        db: Database instance
        root_paths: list of root directory paths to scan

    Returns:
        list of {path, folder}
    """
    # Build set of known file paths
    photos = db.audit.file_rows()
    known_paths = set()
    for i, photo in enumerate(photos):
        if progress:
            progress(i, len(photos), photo["filename"], "Indexing catalog paths")
        known_paths.add(os.path.join(photo["folder_path"], photo["filename"]))

    untracked = []
    scanned = 0
    for root in root_paths:
        if progress:
            progress(scanned, 0, root)
        # prune_scan_dirs filters only children; if the root is, or sits
        # inside, an excluded bundle (e.g. a stale folder row pointing at
        # ``.../Photos Library.photoslibrary/originals``), os.walk would
        # still open it. Reject the whole subtree before we touch it so
        # the audit can't trip the macOS TCC prompt either. This must run
        # BEFORE ``os.path.isdir`` — isdir follows symlinks and stat's the
        # target, so for a directly selected bundle (or a symlink to one)
        # the existence test alone is enough to trip TCC.
        if is_excluded_scan_path(root):
            continue
        if not os.path.isdir(root):
            continue
        # safe_scan_walk replaces os.walk + prune_scan_dirs so we never
        # stat-follow a symlinked excluded bundle (e.g. a child like
        # ``LibraryAlias -> Photos Library.photoslibrary``) — the os.walk
        # classification call alone would re-trip the macOS TCC prompt.
        # rglob offered no way to stop descending; this walker does.
        for dirpath, _dirnames, filenames in safe_scan_walk(root):
            if progress:
                progress(0, 0, dirpath)
            for name in filenames:
                if progress:
                    progress(scanned, 0, name)
                scanned += 1
                if name.startswith(".") or os.path.splitext(name)[1].lower() not in SUPPORTED_EXTENSIONS:
                    continue
                full = os.path.join(dirpath, name)
                if full in known_paths:
                    continue
                # safe_scan_walk surfaces dangling symlinks (and other
                # non-regular entries) in ``filenames``; the prior
                # Path.rglob path gated on f.is_file(). scanner.scan skips
                # non-files via os.path.isfile, so flagging one here would
                # raise an untracked-image warning a rescan can never
                # clear. os.path.isfile follows symlinks and returns False
                # (not raise) for dangling targets.
                if not os.path.isfile(full):
                    continue
                untracked.append({"path": full, "folder": dirpath})

    log.info("Untracked check: %d untracked files found", len(untracked))
    return untracked


def check_stray_sidecars(root_paths, progress=None):
    """Find .xmp sidecar files with no corresponding file on disk.

    Matches both sidecar naming styles: ``bird.xmp`` next to ``bird.jpg``
    (Vireo/Lightroom) and ``bird.jpg.xmp`` (darktable). A sidecar whose
    image exists but isn't in the DB is the untracked check's problem,
    not a stray — import would re-attach it. Comparison is
    case-insensitive so ``BIRD.JPG`` matches ``bird.xmp``.

    Any non-sidecar file counts as the sidecar's owner, not just the
    formats Vireo can import: ``IMGP0001.PEF``, ``IMG_1234.HEIC`` and
    ``clip.MP4`` carry Lightroom/darktable sidecars too, and a sidecar
    beside them holds the user's edits.

    Returns:
        list of {path, folder}
    """
    strays = []
    scanned = 0
    for root in root_paths:
        if progress:
            progress(scanned, 0, root)
        # Reject excluded bundles before ``os.path.isdir`` — isdir follows
        # symlinks and stat's the target, which is enough to trip the macOS
        # TCC prompt for a directly selected bundle or a symlink to one.
        if is_excluded_scan_path(root):
            continue
        if not os.path.isdir(root):
            continue
        # See check_untracked_files for why safe_scan_walk supersedes
        # os.walk + prune_scan_dirs here.
        for dirpath, _dirnames, filenames in safe_scan_walk(root):
            if progress:
                progress(0, 0, dirpath)
            image_names = set()
            xmps = []
            for name in filenames:
                if progress:
                    progress(scanned, 0, name)
                scanned += 1
                if name.startswith("."):
                    continue
                # safe_scan_walk classifies entries with follow_symlinks=False,
                # so a symlink to a directory named like an image/sidecar (e.g.
                # ``Albums/ghost.xmp -> RealAlbum``) lands in ``filenames``
                # instead of ``dirnames``. Without this guard the loop would
                # treat the link as a real sidecar or image — bogus stray
                # reports plus a delete that would unlink a real directory.
                # Matches the os.path.isfile guard in check_untracked_files.
                if not os.path.isfile(os.path.join(dirpath, name)):
                    continue
                if is_sidecar_name(name):
                    xmps.append(name)
                else:
                    image_names.update(owner_keys(name))
            for x in xmps:
                if sidecar_owner_key(x) not in image_names:
                    strays.append(
                        {"path": os.path.join(dirpath, x), "folder": dirpath}
                    )

    log.info("Stray sidecar check: %d stray sidecars found", len(strays))
    return strays


def _is_under_roots(path, real_roots):
    """True if ``path`` resolves to a location inside one of the roots.

    ``real_roots`` must already be realpath'd. The trailing-separator
    prefix check prevents ``/roota-evil`` from matching root ``/roota``.
    """
    real = os.path.realpath(path)
    return any(
        real.startswith(root.rstrip(os.sep) + os.sep) for root in real_roots
    )


def delete_stray_sidecars(paths, allowed_roots, trash_paths=None):
    """Move sidecar files to the Trash, re-verifying each is still a stray.

    Each path must end in .xmp and must still have no matching file
    beside it at deletion time — the list the client holds may be
    stale (the user could have restored the photo since the check ran),
    and a sidecar with a living image is data, not litter.

    ``allowed_roots`` confines deletions to the audited folders: the
    client-supplied list is untrusted input, so any path that does not
    resolve to a location under one of the roots (the same library
    root folders the sidecars check scans) is refused. Both sides are
    realpath'd so symlinks can't smuggle a path outside the library.

    ``trash_paths`` is the app's ``TrashService.trash_paths``, returning
    ``(moved, successful, failures)``. Without one, files are
    unlinked; the route always passes it so a mistaken delete stays
    recoverable.

    Returns the number of files actually removed.
    """
    real_roots = [os.path.realpath(r) for r in allowed_roots]
    targets = []
    for p in paths:
        if not isinstance(p, str) or not is_sidecar_name(p):
            continue
        if not _is_under_roots(p, real_roots):
            log.warning(
                "Refusing to delete sidecar outside library roots: %s", p
            )
            continue
        if not os.path.isfile(p):
            continue
        # Same ownership rule as check_stray_sidecars, except that hidden
        # owners count: the paths are client-supplied, so ``.bird.jpg.xmp``
        # beside a hidden ``.bird.jpg`` must not slip into the Trash.
        if sidecar_has_owner(p):
            continue
        targets.append(p)
    targets = list(dict.fromkeys(targets))
    if trash_paths is not None:
        if not targets:
            deleted = 0
        else:
            deleted, _successful, failures = trash_paths(targets)
            for failure in failures:
                log.warning(
                    "Failed to move stray sidecar to Trash: %s", failure,
                )
        log.info("Moved %d stray sidecars to Trash", deleted)
        return deleted
    deleted = 0
    for p in targets:
        try:
            os.unlink(p)
            deleted += 1
        except OSError:
            log.exception("Failed to delete stray sidecar %s", p)
    log.info("Deleted %d stray sidecars", deleted)
    return deleted


def _record_integrity_runs(db, stats):
    """Record a completed verification as both the integrity and orphans run."""
    problems = stats["modified"] + stats["corrupt"] + stats["unreadable"]
    with db.transaction():
        db.audit.record_run("integrity", problems)
        # This walk just applied the orphans check's exact predicate to
        # its exact population, so record that result too. Missing files
        # stay under the orphans check (where the UI offers the right
        # remediation) instead of inflating the integrity count, and a
        # stale clean orphans verdict can't keep the banner green after
        # this run saw a missing file.
        db.audit.record_run("orphans", stats["missing"])


def _record_hash_verdict(db, photo, actual, disk_mtime, stats):
    """Store the verdict for a photo whose current content hash is ``actual``."""
    from scanner import EMPTY_FILE_SHA256

    stats["checked"] += 1
    if actual is None:
        db.audit.update_photo_hash_check(photo["id"], "unreadable")
        stats["unreadable"] += 1
    elif not photo["file_hash"]:
        # Zero-byte placeholders must NOT have the empty SHA baselined
        # back in: scanner.py deliberately clears file_hash for empty
        # files so they don't collide as exact duplicates of every
        # other zero-byte image in the archive. Mark the row "ok"
        # without writing file_hash so its NULL state survives audits.
        if actual == EMPTY_FILE_SHA256:
            db.audit.update_photo_hash_check(photo["id"], "ok")
        else:
            db.audit.update_photo_hash_check(photo["id"], "ok", file_hash=actual)
        stats["baselined"] += 1
    elif actual == photo["file_hash"]:
        db.audit.update_photo_hash_check(photo["id"], "ok")
        stats["ok"] += 1
    else:
        db_mtime = photo["file_mtime"]
        # 1s tolerance: FAT/exFAT mtimes have 2s resolution and copies
        # can round; a sub-second wobble is not evidence of an edit.
        if (
            disk_mtime is not None
            and db_mtime is not None
            and abs(disk_mtime - db_mtime) > 1.0
        ):
            status = "modified"
        else:
            status = "corrupt"
        db.audit.update_photo_hash_check(photo["id"], status)
        stats[status] += 1


def _read_hash(photo):
    """Do every disk read outside the writer transaction, including network stats."""
    from scanner import compute_file_hash

    path = os.path.join(photo["folder_path"], photo["filename"])
    try:
        actual = compute_file_hash(path)
    except OSError:
        return photo, None, None
    mtime = None
    if actual != photo["file_hash"]:
        with suppress(OSError):
            mtime = os.path.getmtime(path)
    return photo, actual, mtime


def _commit_hash_checks(db, pending, stats, *, retrying=False):
    """Return rows whose catalog baseline changed during the disk read."""
    if not pending:
        return []
    retry = []
    with db.transaction(immediate=True, retry_busy=True):
        ids = [photo["id"] for photo, _, _ in pending]
        current = {row["id"]: row for row in db.audit.get_integrity_photos(ids)}
        for photo, actual, mtime in pending:
            row = current.get(photo["id"])
            if row is None:
                continue
            # If a correction committed after our read, the old digest
            # cannot establish a verdict for the newly cataloged bytes.
            if (row["filename"] != photo["filename"] or row["folder_path"] != photo["folder_path"]
                    or (row["file_hash"] != photo["file_hash"] and row["file_hash"] != actual)):
                if retrying:
                    raise RuntimeError(f"{row['filename']} changed repeatedly during verification. Run it again.")
                retry.append(row)
                continue
            _record_hash_verdict(db, row, actual, mtime, stats)
    return retry


def _hash_if_present(photo):
    if not os.path.exists(os.path.join(photo["folder_path"], photo["filename"])):
        return None
    return _read_hash(photo)


def _verified_read(photo, volumes, *, before_pause=None, retrying=False):
    read = _read_hash if retrying else _hash_if_present
    if not volumes:
        return read(photo)
    return volumes.read(
        photo["folder_path"], read, photo, before_pause=before_pause,
        failed=lambda result: result is None or result[1] is None,
    )


def _flush_hash_checks(db, pending, stats, should_cancel, pause_requested, pause_callback, volumes):
    retry = _commit_hash_checks(db, pending, stats)
    pending.clear()
    for row in retry:
        if stats["cancelled"] or (should_cancel and should_cancel()):
            stats["cancelled"] = True
            return
        if pause_requested and pause_requested() and pause_callback:
            pause_callback()
            if should_cancel and should_cancel():
                stats["cancelled"] = True
                return
        # Retries are rare. Publish each verdict before the next checkpoint.
        _commit_hash_checks(db, [_verified_read(row, volumes, retrying=True)], stats, retrying=True)


def verify_hashes(db, progress_cb=None, should_cancel=None, pause_requested=None, pause_callback=None, *,
                  record=True, missing_cb=None, volumes=None):
    """Re-hash each available library photo and compare against the stored SHA-256.

    Verdicts per photo (stored in photos.hash_status):
    - ``ok``: content matches the stored hash.
    - ``modified``: content differs AND the file's mtime moved — the file
      was edited outside Vireo since the last scan; a rescan refreshes it.
    - ``corrupt``: content differs but the mtime is unchanged — nothing
      legitimately wrote the file, which is the bit-rot signature.
      Restore from backup, then re-verify or accept.
    - ``unreadable``: the file exists but could not be read.

    Photos with no stored hash (imported before hashing existed) are
    baselined: the current content hash is stored and counted separately
    so the run summary doesn't claim they were "verified" against history.
    Missing files are not hashed — they're the orphans check's territory,
    and since this walk covers exactly the population and existence
    predicate check_orphans uses, a completed run also records the
    orphans result. Without that, deleting a file and re-running only
    this check would leave a stale clean orphans verdict standing and
    the summary could go green right after the verifier saw a missing
    file.

    Args:
        db: Database for this catalog
        progress_cb: optional callable(current, total, filename)
        should_cancel: optional cancellation-only callable() -> bool, checked per file
        pause_requested: optional non-parking probe; a pending pause commits
            the current batch before pause_callback may park the worker
        pause_callback: optional safe checkpoint, called after that commit
        record: publish workspace verdicts here unless the job stores them
        missing_cb: receives missing originals for the matching Orphans report

    Returns stats dict: {checked, ok, baselined, modified, corrupt,
    unreadable, missing, cancelled}
    """
    pending = []
    photos = db.audit.get_integrity_photos()
    total = len(photos)
    stats = {
        "checked": 0, "ok": 0, "baselined": 0, "modified": 0,
        "corrupt": 0, "unreadable": 0, "missing": 0, "cancelled": False,
    }

    def flush():
        _flush_hash_checks(db, pending, stats, should_cancel, pause_requested, pause_callback, volumes)

    for i, photo in enumerate(photos):
        # Publish the completed prefix before parking.
        if pause_requested and pause_requested():
            flush()
            if stats["cancelled"]:
                break
            if pause_callback:
                pause_callback()
        if should_cancel and should_cancel():
            stats["cancelled"] = True
            break
        if progress_cb:
            progress_cb(i + 1, total, photo["filename"])

        verdict = _verified_read(photo, volumes, before_pause=flush)
        if verdict is None:
            stats["missing"] += 1
            if missing_cb:
                missing_cb({"photo_id": photo["id"], "filename": photo["filename"],
                            "folder_path": photo["folder_path"]})
            continue

        pending.append(verdict)
        if len(pending) == 100:
            flush()
            if stats["cancelled"]:
                break

    flush()

    # A cancelled run verified only a prefix of the library — recording it
    # would let the summary banner claim coverage that doesn't exist.
    if pause_callback:
        pause_callback()
    if should_cancel and should_cancel():
        stats["cancelled"] = True
    if record and not stats["cancelled"]:
        _record_integrity_runs(db, stats)

    log.info(
        "Hash verification: %d checked, %d ok, %d baselined, %d modified, "
        "%d corrupt, %d unreadable, %d missing%s",
        stats["checked"], stats["ok"], stats["baselined"], stats["modified"],
        stats["corrupt"], stats["unreadable"], stats["missing"],
        " (cancelled)" if stats["cancelled"] else "",
    )
    return stats


def check_integrity(db):
    """Return the current integrity state without re-hashing anything.

    Reads the verdicts stored by the last verify_hashes run plus coverage
    stats, so the UI can show flagged files (and how stale the check is)
    without paying for a full re-hash.
    """
    return {
        "flagged": db.audit.get_integrity_flagged(),
        "stats": db.audit.get_integrity_stats(),
    }


def accept_current_hash(db, photo_ids):
    """Accept a file's current content as the new baseline hash.

    For files flagged 'modified' (or 'corrupt' if the user decides the
    change is legitimate): re-hash from disk, store as the new baseline,
    and clear the flag. The DB's file_mtime is left alone so the scanner's
    own change detection still reprocesses the file on the next scan.

    Returns the number of photos updated.
    """
    from scanner import EMPTY_FILE_SHA256, compute_file_hash

    folders = {f["id"]: f["path"] for f in db.folders.tree()}
    accepted = 0
    for pid in photo_ids:
        photo = db.photos.get(pid)
        if not photo:
            continue
        folder_path = folders.get(photo["folder_id"], "")
        path = os.path.join(folder_path, photo["filename"])
        try:
            new_hash = compute_file_hash(path)
        except OSError:
            log.warning("Cannot accept hash for unreadable file %s", path)
            continue
        # Zero-byte placeholders must NOT land EMPTY_FILE_SHA256 in
        # photos.file_hash — mirrors the scanner / verify_hashes rule.
        # Without this, accepting a flagged zero-byte file reintroduces
        # the very duplicate identity the rest of the system tries to
        # keep out, so every empty placeholder would resurface as
        # exact-duplicate-of-every-other-empty-file until a rescan
        # repaired it. Clearing the column also drops any pre-truncation
        # hash that was the original cause of the modified/corrupt flag.
        try:
            file_size = os.path.getsize(path)
        except OSError:
            file_size = None
        with db.transaction():
            if new_hash == EMPTY_FILE_SHA256 and file_size == 0:
                db.audit.update_photo_hash_check(pid, "ok", clear_file_hash=True)
            else:
                db.audit.update_photo_hash_check(pid, "ok", file_hash=new_hash)
        accepted += 1
    log.info("Accepted current hash for %d photos", accepted)
    return accepted


def build_summary(db, *, review=None):
    """Aggregate every audit check into one archive-integrity verdict.

    Statuses:
    - ``intact``: all checks ran, none found problems, and every photo
      has been hash-verified at least once.
    - ``stale``: checks are clean but some photos (e.g. new imports)
      have never been hash-verified.
    - ``problems``: at least one check found something, or a library
      folder is marked missing.
    - ``unverified``: at least one check has never run.

    Missing folders force ``problems`` regardless of check results:
    every scoped query the checks run on excludes folders flagged
    ``missing``, so without this an entire offline folder of photos
    would silently drop out of every check and the banner could show
    green over a gone library. The payload carries ``missing_folders``
    and ``missing_folder_photos`` so the UI can say exactly that.

    Per-check entries carry ran_at so the UI can show how old each
    verdict is — the green light means "verified, at these times", never
    "no evidence of problems".
    """
    runs = db.audit.reports(review) if review else db.audit.get_runs()
    stats = db.audit.get_integrity_stats()
    missing_folders = db.folders.missing()

    checks = {}
    for name in ("drift", "orphans", "untracked", "sidecars", "subjects", "clocks", "gps"):
        if not review or name not in ("untracked", "sidecars"):
            checks[name] = runs.get(name)

    integrity_run = runs.get("integrity")
    if integrity_run:
        # problem_count comes live from the photos table, not the recorded
        # row, so accepting a hash updates the banner without a re-run.
        checks["integrity"] = {
            "ran_at": integrity_run["ran_at"],
            "problem_count": stats["flagged"],
        }
    else:
        checks["integrity"] = None

    ran = [c for c in checks.values() if c is not None]
    problem_count = sum(c["problem_count"] for c in ran)

    if missing_folders:
        # A missing folder is direct evidence of a problem, even when
        # checks haven't all run — it outranks "unverified".
        status = "problems"
    elif len(ran) < len(checks):
        status = "unverified"
    elif problem_count > 0:
        status = "problems"
    elif stats["unchecked"] > 0:
        status = "stale"
    else:
        status = "intact"

    return {
        "status": status,
        "problem_count": problem_count,
        "missing_folders": len(missing_folders),
        "missing_folder_photos": sum(
            f["photo_count"] for f in missing_folders
        ),
        "checks": checks,
        "integrity": stats,
    }


def resolve_drift(db, photo_id, direction):
    """Resolve a drift for a single photo.

    Args:
        db: Database instance
        photo_id: photo to resolve
        direction: 'use_db' queues XMP write, 'use_xmp' updates DB from XMP
    """
    if direction == "use_db":
        # Drift compares flat dc:subject values. An extra flat tag can
        # also name a parent in a Lightroom hierarchy that must survive.
        drift = drift_for_photo(db, photo_id)
        if drift:
            if direction not in drift["resolutions"]:
                return False
            for name in drift["added_in_xmp"]:
                db.pending_changes.queue(photo_id, "keyword_remove_flat", name)
        for kw in db.photo_keywords.get_for_photo(photo_id):
            db.pending_changes.queue(photo_id, "keyword_add", kw["name"])
        return True
    if direction == "use_xmp":
        from sync import sync_from_xmp

        return sync_from_xmp(db, [photo_id]) == 1
    return False


def remove_orphans(db, photo_ids):
    """Delete DB entries for orphaned photos.

    Args:
        db: Database instance
        photo_ids: list of photo ids to remove
    """
    with db.transaction():
        db.audit.remove_orphan_rows(photo_ids)
        db.folders.update_counts()
    log.info("Removed %d orphan entries", len(photo_ids))


def import_untracked(db, paths, vireo_dir=None, thumb_cache_dir=None):
    """Import untracked files into the database by scanning them.

    Args:
        db: Database instance
        paths: list of file paths to import
        vireo_dir: path to the vireo data directory (parent of
            ``working/`` and ``previews/``). Required for derived-cache
            invalidation and working-copy extraction to fire — scanner
            can't guess it because ``--db`` and ``--thumb-dir`` are
            independently configurable. When omitted, a rescan that
            detects a content change will leave stale caches in place.
        thumb_cache_dir: configured thumbnail cache directory. Forwarded
            to the scanner so invalidation targets the real cache even
            when ``--thumb-dir`` points outside ``vireo_dir/thumbnails``.
    """
    from file_identity import catalog_folder_path
    from new_images import invalidate_new_images_after_scan
    from scanner import ScanOptions, scan

    # Group by parent directory
    dirs = {}
    for path in paths:
        path = os.path.abspath(path)
        dirs.setdefault(os.path.dirname(path), set()).add(path)

    def selected_catalog_files(directory, files):
        folder_path = catalog_folder_path(db, directory)
        names = {os.path.basename(p) for p in files}
        rows = db.audit.cataloged_names_in_folder(folder_path)
        return names.intersection(os.path.basename(row[0]) for row in rows)

    imported = 0
    for d, files in dirs.items():
        before = selected_catalog_files(d, files)
        try:
            scan(d, db, options=ScanOptions(
                incremental=True, recursive=False,
                restrict_dirs=[d], restrict_files=files,
                vireo_dir=vireo_dir,
                thumb_cache_dir=thumb_cache_dir,
            ))
            imported += len(selected_catalog_files(d, files) - before)
        finally:
            # scanner.scan commits photo rows incrementally, so even a
            # mid-scan failure can leave DB state that invalidates cached
            # new-image counts. Mirrors the try/finally in pipeline_job
            # and the api_job_scan handler.
            try:
                invalidate_new_images_after_scan(db, d)
            except Exception:  # broad: cache invalidation is best-effort; the import already committed
                log.exception(
                    "Failed to invalidate new-images cache for %s", d
                )
    return imported


def confirmed_orphan_ids(db, photo_ids):
    """Recheck selected library originals, treating offline files separately from missing files."""
    import stat

    confirmed = []
    for pid in db.photo_visibility.visible_photo_ids(photo_ids):
        row = db.audit.photo_location(pid)
        if not row:
            continue
        try:
            with os.scandir(row["path"]):
                pass
            try:
                mode = os.stat(os.path.join(row["path"], row["filename"])).st_mode
                if stat.S_ISREG(mode):
                    continue
            except FileNotFoundError:
                confirmed.append(pid)
        except OSError:
            continue
    return confirmed
