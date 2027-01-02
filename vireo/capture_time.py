"""Capture-time and timezone repair helpers."""

import hashlib
import json
import logging
import os
import re
import shutil
import sqlite3
import subprocess
from contextlib import contextmanager, nullcontext
from datetime import UTC, datetime, timedelta
from threading import Lock

import capture_time_copies
import capture_time_verification as verification
from capture_time_shift import Shift, companion_shift
from metadata import _exiftool_command, extract_metadata
try:
    from .proc import no_window_kwargs
except ImportError:
    from proc import no_window_kwargs

log = logging.getLogger(__name__)

OFFSET_RE = re.compile(r"^([+-])(\d{2}):(\d{2})$")


_active_corrections = set()
_correction_lock = Lock()


def capture_time_token(states):
    """Fingerprint the selected catalog rows as they were when reviewed."""
    encoded = json.dumps(sorted(states), separators=(",", ":")).encode()
    return hashlib.sha256(encoded).hexdigest()


def place_clock_token(folder_id, ids, rows):
    """Bind the reviewed set to its full folder of clock evidence."""
    evidence = capture_time_token(tuple(row) for row in rows)
    return f"place:{folder_id}:{evidence}:{capture_time_token(ids)}"


def current_capture_time_token(db, ids, expected=None):
    if expected and expected.startswith("place:"):
        folder_id = int(expected.split(":", 2)[1])
        if not 0 < folder_id < 2**63:
            raise ValueError("Invalid clock evidence folder")
        return place_clock_token(folder_id, ids, db.audit.camera_clock_rows(folder_id))
    return capture_time_token(db.photos.capture_time_states(ids))


def capture_time_plan(db, photo_ids, body):
    """Validate each disjoint step against one snapshot and guard their union."""
    dependents = body.get("dependent_shifts", [])
    if not isinstance(dependents, list):
        raise ValueError("dependent_shifts must be a list")
    if (dependents or "expected_state" in body) and not isinstance(body.get("expected_state"), str):
        raise ValueError("A reviewed capture-time correction requires an expected_state token")
    expected = body.get("expected_state", "")
    if expected.startswith("place:"):
        if dependents or current_capture_time_token(db, photo_ids, expected) != expected:
            raise RuntimeError("The place or clock evidence changed. Review the photos again.")
        return photo_ids, {}, expected
    shifts = {}
    selected = set(photo_ids)
    groups = [(photo_ids, body.get("expected_state"))]
    for step in dependents:
        if not isinstance(step, dict) or type(step.get("shift_minutes")) is not int:
            raise ValueError("Each dependent shift needs an integer minute shift")
        ids = step.get("photo_ids")
        if not isinstance(ids, list) or not ids or any(type(pid) is not int for pid in ids):
            raise ValueError("Each dependent shift needs photo IDs")
        if len(selected) + len(ids) > 50000 or selected.intersection(ids) or len(set(ids)) != len(ids):
            raise ValueError("Correction steps must contain at most 50000 distinct photos in total")
        if not isinstance(step.get("expected_state"), str):
            raise ValueError("Dependent shifts require reviewed capture-time evidence")
        selected.update(ids)
        mode = step.get("mode", "manual")
        if mode not in ("manual", "set_offset"):
            raise ValueError("Dependent shifts must use manual or set_offset mode")
        _, minutes, offset = _normalize_inputs(mode, step.get("target_offset"), step["shift_minutes"])
        shifts.update(dict.fromkeys(ids, minutes if offset is None else (minutes, offset)))
        groups.append((ids, step["expected_state"]))
    states = {row[0]: row for row in db.photos.capture_time_states(list(selected))}
    for ids, expected in groups:
        if expected is not None and expected != capture_time_token(states[i] for i in ids if i in states):
            raise RuntimeError("The capture-time evidence changed. Review the photos again.")
    return [*photo_ids, *shifts], shifts, capture_time_token(states.values())


@contextmanager
def guard_capture_time(db, ids, expected):
    keys = set(ids)
    with _correction_lock:
        if keys & _active_corrections:
            raise ValueError("A capture-time correction is already running for these photos.")
        _active_corrections.update(keys)
    try:
        if current_capture_time_token(db, ids, expected) != expected:
            raise ValueError("The capture-time evidence changed. Review the photos again.")
        yield
    finally:
        with _correction_lock:
            _active_corrections.difference_update(keys)


def parse_offset_minutes(value):
    """Return UTC offset minutes for '+HH:MM' / '-HH:MM', or None."""
    if value is None:
        return None
    match = OFFSET_RE.match(str(value).strip())
    if not match:
        return None
    sign, hh, mm = match.groups()
    hours = int(hh)
    minutes = int(mm)
    if minutes > 59:
        return None
    if sign == "+" and (hours > 14 or (hours == 14 and minutes > 0)):
        return None
    if sign == "-" and (hours > 12 or (hours == 12 and minutes > 0)):
        return None
    total = hours * 60 + minutes
    return -total if sign == "-" else total


def validate_offset(value):
    if parse_offset_minutes(value) is None:
        raise ValueError("offset must use +HH:MM or -HH:MM")
    return str(value).strip()


def _has_key(row, key):
    keys = row.keys() if hasattr(row, "keys") else row
    return key in keys


def _exif_group(photo):
    raw = photo["exif_data"] if _has_key(photo, "exif_data") else None
    if not raw:
        return {}
    try:
        metadata = json.loads(raw)
    except (TypeError, ValueError):
        return {}
    if not isinstance(metadata, dict):
        return {}
    exif = metadata.get("EXIF")
    return exif if isinstance(exif, dict) else {}


def _capture_datetime(photo):
    exif = _exif_group(photo)
    value = exif.get("DateTimeOriginal") or exif.get("CreateDate")
    if value:
        try:
            dt = datetime.strptime(str(value), "%Y:%m:%d %H:%M:%S")
            subsec = exif.get("SubSecTimeOriginal") or exif.get("SubSecTime")
            if subsec is not None:
                digits = "".join(ch for ch in str(subsec).strip() if ch.isdigit())
                if digits:
                    dt = dt.replace(microsecond=int(digits[:6].ljust(6, "0")))
            return dt
        except (TypeError, ValueError):
            pass

    value = photo["timestamp"] if _has_key(photo, "timestamp") else None
    if not value:
        return None
    try:
        return datetime.fromisoformat(str(value))
    except (TypeError, ValueError):
        return None


def _capture_offset(photo):
    exif = _exif_group(photo)
    return (
        exif.get("OffsetTimeOriginal")
        or exif.get("OffsetTime")
        or exif.get("OffsetTimeDigitized")
    )


def _normalize_subsec(subsec):
    if subsec is None:
        return None
    digits = "".join(ch for ch in str(subsec).strip() if ch.isdigit())
    if not digits:
        return None
    return int(digits[:6].ljust(6, "0"))


def _normalize_inputs(mode, target_offset, shift_minutes):
    """Validate user inputs and return (target_minutes, manual_shift, target_offset_str).

    ``preserve_instant`` sets the offset and moves the clock time by the
    offset difference, so the moment of capture stays. ``set_offset`` sets the
    offset and moves the clock time by ``shift_minutes`` (0 keeps it), for a
    camera whose recorded time zone was wrong while its clock showed local
    time, or whose clock was also off. In ``manual`` mode ``target_offset`` is
    intentionally ignored so a stale or prefilled value can't silently
    overwrite ``OffsetTime*`` tags when the user only asked for a minute shift.
    """
    if mode in ("manual", "set_offset"):
        if isinstance(shift_minutes, bool):
            raise ValueError("shift_minutes must be an integer")
        try:
            manual_shift = int(shift_minutes or 0)
        except (TypeError, ValueError) as exc:
            raise ValueError("shift_minutes must be an integer") from exc
        target_minutes = None
        target_offset_str = None
        if mode == "set_offset":
            if parse_offset_minutes(target_offset) is None:
                raise ValueError("target_offset is required for set_offset")
            target_offset_str = validate_offset(target_offset)
    elif mode == "preserve_instant":
        target_minutes = parse_offset_minutes(target_offset)
        if target_minutes is None:
            raise ValueError("target_offset is required for preserve_instant")
        manual_shift = None
        target_offset_str = validate_offset(target_offset)
    else:
        raise ValueError("mode must be preserve_instant, set_offset or manual")
    return target_minutes, manual_shift, target_offset_str


def _photo_shift_minutes(mode, target_minutes, manual_shift, photo):
    """Return the signed minute shift for a single photo, or raise ValueError."""
    if mode in ("manual", "set_offset"):
        return manual_shift
    current_minutes = parse_offset_minutes(_capture_offset(photo))
    if current_minutes is None:
        raise ValueError("current offset not found; use a manual time shift")
    return target_minutes - current_minutes


def _offset_tags_already_target(photo, target_offset):
    """Return True when all OffsetTime* tags are present and match target."""
    if not target_offset:
        return True
    exif = _exif_group(photo)
    values = [
        exif.get("OffsetTime"),
        exif.get("OffsetTimeOriginal"),
        exif.get("OffsetTimeDigitized"),
    ]
    return all(value and str(value).strip() == target_offset for value in values)


def _is_noop_adjustment(target_offset, photo_shift, photo):
    return photo_shift == 0 and _offset_tags_already_target(photo, target_offset)


def format_preview_timestamp(dt):
    if dt is None:
        return None
    base = dt.strftime("%Y-%m-%d %H:%M:%S")
    if dt.microsecond:
        frac = f"{dt.microsecond:06d}".rstrip("0")
        return f"{base}.{frac}"
    return base


def build_capture_time_preview(photos, *, mode, target_offset=None, shift_minutes=None, limit=5):
    """Return sample before/after rows for the selected photos.

    For ``preserve_instant`` each sampled photo gets its own shift based on its
    own current offset, so a selection with mixed offsets is shown accurately
    instead of being collapsed onto a single shift derived from the first photo.
    """
    sample = list(photos)[: max(1, int(limit))]
    target_minutes, manual_shift, target_offset_str = _normalize_inputs(
        mode, target_offset, shift_minutes
    )

    rows = []
    shifts_seen = []
    for photo in sample:
        dt = _capture_datetime(photo)
        current_offset = _capture_offset(photo)
        try:
            shift = _photo_shift_minutes(mode, target_minutes, manual_shift, photo)
        except ValueError:
            shift = None
        after = (
            dt + timedelta(minutes=shift)
            if (dt is not None and shift is not None)
            else None
        )
        if shift is not None:
            shifts_seen.append(shift)
        rows.append(
            {
                "photo_id": photo["id"],
                "filename": photo["filename"],
                "before_time": format_preview_timestamp(dt),
                "before_offset": current_offset,
                "after_time": format_preview_timestamp(after),
                "after_offset": target_offset_str or current_offset,
                "shift_minutes": shift,
            }
        )

    if mode == "preserve_instant" and not shifts_seen:
        raise ValueError("current offset not found; use a manual time shift")

    unanimous = bool(shifts_seen) and all(s == shifts_seen[0] for s in shifts_seen)
    summary_shift = shifts_seen[0] if unanimous else None

    return {
        "mode": mode,
        "shift_minutes": summary_shift,
        "shifts_vary": not unanimous and len(shifts_seen) > 1,
        "target_offset": target_offset_str,
        "samples": rows,
    }


def _shift_args(shift):
    """Shift the camera's own dates. ``capture_time_copies`` sets the XMP and IPTC copies."""
    dates = shift.by_tag()
    if len(set(dates.values())) == 1:
        dates = {"AllDates": shift.taken}
    moves = {f"{group}:{tag}": minutes for tag, minutes in dates.items() for group in ("EXIF", "QuickTime")}
    # The EXIF group reaches the photo's own edit date. A thumbnail can hold
    # another one, which ExifTool changes only by name.
    moves["IFD1:ModifyDate"] = shift.modified
    args = []
    for name, minutes in moves.items():
        if minutes:
            hours, mins = divmod(abs(int(minutes)), 60)
            args.append(f"-{name}{'+=' if minutes > 0 else '-='}0:0:0 {hours}:{mins}:0")
    return args


def _photo_paths(db, photo):
    folder = db.folders.get(photo["folder_id"])
    if not folder:
        return []
    paths = [os.path.join(folder["path"], photo["filename"])]
    companion = photo["companion_path"] if _has_key(photo, "companion_path") else None
    if companion:
        paths.append(os.path.join(folder["path"], companion))
    return paths


def _timestamp_from_exif_group(exif_group):
    dto = exif_group.get("DateTimeOriginal") or exif_group.get("CreateDate")
    if not dto:
        return None
    try:
        dt = datetime.strptime(str(dto), "%Y:%m:%d %H:%M:%S")
        subsec = exif_group.get("SubSecTimeOriginal") or exif_group.get("SubSecTime")
        microsecond = _normalize_subsec(subsec)
        if microsecond is not None:
            dt = dt.replace(microsecond=microsecond)
        return dt.isoformat()
    except (TypeError, ValueError):
        return None


def _corrected_row(verified, primary):
    """Read the full metadata for the catalog only after checking image and time fields."""
    content = verified.content_path
    metadata = extract_metadata([content]).get(content)
    if not metadata:
        raise ValueError("Could not read the corrected metadata")
    exif = metadata.get("EXIF", {})
    timestamp = _timestamp_from_exif_group(exif)
    offset = exif.get("OffsetTimeOriginal") or exif.get("OffsetTime") or exif.get("OffsetTimeDigitized")
    verified.check_paths()
    if (timestamp, offset) != (verified.after_time, verified.after_offset):
        raise ValueError("Catalog metadata differs from the verified capture time")
    metadata, size, mtime = verified.catalog_file(metadata)
    updates = ["exif_data=?", "timestamp=?"]
    params = [json.dumps(metadata), timestamp]
    # An online companion can supply the time, never the missing RAW's identity.
    if primary:
        updates.extend(["file_hash=?", "file_size=?", "file_mtime=?", "hash_status=NULL", "hash_checked_at=NULL"])
        params.extend([verified.corrected_hash, size, mtime])
    return updates, params


def _capture_time_command(exiftool, paths, shift, copies=()):
    """Always request ExifTool's original. Cleanup follows verification and commit."""
    cmd = [exiftool, *_shift_args(shift)]
    if shift.target:
        cmd.extend(
            [
                f"-OffsetTime={shift.target}",
                f"-OffsetTimeOriginal={shift.target}",
                f"-OffsetTimeDigitized={shift.target}",
            ]
        )
    cmd.extend(copies)
    cmd.append("--")
    cmd.extend(paths)
    return cmd


def _run_exiftool(cmd):
    log.debug("ExifTool command: %s", cmd)
    result = subprocess.run(
        [*_exiftool_command(cmd[0]), *cmd[1:]],
        capture_output=True,
        text=True,
        timeout=120,
        **no_window_kwargs(),
    )
    if result.returncode != 0:
        # ExifTool exits 0 on success (warnings included) and 1 when
        # any error occurred — e.g. "0 image files updated, 1 files
        # weren't updated due to errors" for a read-only file. This
        # is a per-photo write, so exit 1 means the write failed;
        # don't copy the read path's (0, 1) tolerance from
        # metadata.py, which only accepts 1 for partial batch output.
        raise RuntimeError((result.stderr or result.stdout or "ExifTool failed").strip())


def _write_capture_time(db, exiftool, photo, paths, catalog_paths, shift, nas=None):
    """Keep originals recoverable even when only part of a pair was written.

    ``nas`` (``capture_time_nas.NasFiles``) corrects copies on this computer
    and sends the NAS only the bytes that differ. It answers ``covers`` with
    False for files it cannot reach, and those are rewritten where they are.
    """
    minutes, target = shift
    primary = paths[0] == catalog_paths[0]
    reviewed = Shift.same(minutes, target)
    # When the photo keeps its moment of capture, the file beside it must end
    # at the same time, whatever clock time and offset it starts with.
    taken, offset = _capture_datetime(photo), _capture_offset(photo)
    before = parse_offset_minutes(offset)
    preserve = target and before is not None and parse_offset_minutes(target) == before + minutes

    def shift_for(path, source):
        if path == catalog_paths[0] or not preserve:
            return reviewed
        try:
            return companion_shift(capture_time_copies.split(source.fields)[0], (taken, offset), minutes, target)
        except ValueError as exc:
            raise ValueError(f"Could not correct {source.path}. {exc}") from exc

    def rewrite(files):
        """Correct and verify ``files``: where to find each of ``paths``."""
        sources = [
            verification.preflight(exiftool, file, photo["file_hash"], taken, offset)
            if path == catalog_paths[0] else verification.preflight(exiftool, file)
            for path, file in zip(paths, files, strict=True)
        ]
        shifts = [shift_for(path, source) for path, source in zip(paths, sources, strict=True)]
        log.info("Running ExifTool capture-time adjustment for photo %s on %d file(s)", photo["id"], len(files))
        # An edited JPEG carries copies of its dates that its RAW does not.
        groups = {}
        for source, each in zip(sources, shifts, strict=True):
            copies = tuple(capture_time_copies.write_args(source.fields, each))
            groups.setdefault((each, copies), []).append(source.path)
        for (each, copies), group in groups.items():
            _run_exiftool(_capture_time_command(exiftool, group, each, copies))
        return [verification.verify(exiftool, source, each) for source, each in zip(sources, shifts, strict=True)]

    remote = nas is not None and nas.covers(paths)
    with nas.corrected(paths, rewrite) if remote else nullcontext(rewrite(paths)) as checks:
        updates, params = _corrected_row(checks[0], primary)
    if nas is not None and not remote:
        nas.sent_whole(paths)
    with db.transaction():
        db.photos.update_capture_time(photo, updates, params)
        if any(path in paths for path in catalog_paths[1:]):
            db.companion_pairing.delete_identities(photo["id"])
        changed_at = datetime.now(UTC).isoformat()
        for check in checks:
            db.photos.record_capture_time(
                photo["id"], changed_at, os.path.basename(check.original.path),
                check.before_time, check.before_offset, check.after_time, check.after_offset,
                check.original.digest, check.corrected_hash,
            )
        db.model_runs.carry_corrected_inputs([photo["id"]])
    return checks


def _capture_time_summary(
    written, skipped, failed, failures, shifts_used, target_offset_str,
):
    """The job result of a capture-time adjustment run."""
    unanimous = bool(shifts_used) and all(s == shifts_used[0] for s in shifts_used)
    summary_shift = shifts_used[0] if unanimous else None
    log.info(
        "Capture-time adjustment finished: %d updated, %d skipped, %d failed",
        written,
        skipped,
        failed,
    )

    return {
        "updated": written,
        "skipped": skipped,
        "failed": failed,
        "failures": failures[:20],
        "shift_minutes": summary_shift,
        "shifts_vary": not unanimous and len(shifts_used) > 1,
        "target_offset": target_offset_str,
    }


def _finish_backups(summary, verified, keep, cancelled, cancel_check, recovery_files):
    summary["verified_files"] = len(verified)
    removed = 0
    if verified and not (keep or cancelled or summary["failed"]):
        removed, error = verification.remove_verified_backups(verified, cancel_check)
        if error:
            summary["cleanup_error"] = error
    summary["backups_removed"] = removed
    summary["backup_files"] = removed < len(verified) or recovery_files
    return summary


def _left_backup(paths, nas):
    # The share can go on reporting an older listing for a while, so the NAS
    # writer answers for the backups it made.
    return any(os.path.lexists(p + "_original") for p in paths) or (nas is not None and nas.kept_backup(paths))


def _selected_sources(db, photo_ids):
    photos = db.photos.capture_time_sources(photo_ids)
    if not photos or len(photos) != len(photo_ids) or len(set(photo_ids)) != len(photo_ids):
        raise ValueError("Some selected photos are no longer available. Review the photos again.")
    return photos


def _resolve_photo_shift(photo, dependent_shifts, mode, target_minutes, manual_shift, target_offset_str):
    dependent_shift = (dependent_shifts or {}).get(photo["id"])
    if dependent_shift is None:
        return _photo_shift_minutes(mode, target_minutes, manual_shift, photo), target_offset_str
    if isinstance(dependent_shift, int):
        return dependent_shift, None
    return dependent_shift


def adjust_capture_time(
    db,
    photo_ids,
    *,
    mode,
    target_offset=None,
    shift_minutes=None,
    keep_backups=True,
    progress_callback=None,
    cancel_check=None,
    dependent_shifts=None,
    review_interrupted=None,
    nas=None,
):
    """Apply a capture-time correction to selected photos via ExifTool.

    ``nas`` (``capture_time_nas.NasFiles``) handles files on a saved NAS."""
    from metadata import find_exiftool

    exiftool = find_exiftool() or shutil.which("exiftool")
    if exiftool is None:
        raise RuntimeError("exiftool is not installed")

    target_minutes, manual_shift, target_offset_str = _normalize_inputs(
        mode, target_offset, shift_minutes
    )

    photos = _selected_sources(db, photo_ids)
    verified = []

    log.info("Starting capture-time adjustment for %d photo(s)", len(photos))
    written = skipped = failed = 0
    recovery_files = False
    failures = []
    total = len(photos)
    shifts_used = []
    for index, photo in enumerate(photos, start=1):
        if cancel_check and cancel_check():
            break
        if review_interrupted and review_interrupted():
            failed += total - index + 1
            failures.append({"photo_id": photo["id"], "filename": photo["filename"],
                             "error": "Clock correction paused. Review the remaining place evidence again."})
            break
        catalog_paths = _photo_paths(db, photo)
        paths = [p for p in catalog_paths if os.path.exists(p)]
        if not paths:
            failed += 1
            failures.append({"photo_id": photo["id"], "error": "source file not found"})
            if progress_callback:
                progress_callback(index, total, photo["filename"])
            continue

        try:
            photo_shift, output_offset = _resolve_photo_shift(
                photo, dependent_shifts, mode, target_minutes, manual_shift, target_offset_str,
            )
        except ValueError as exc:
            failed += 1
            failures.append(
                {"photo_id": photo["id"], "filename": photo["filename"], "error": str(exc)}
            )
            if progress_callback:
                progress_callback(index, total, photo["filename"])
            continue

        has_companion = _has_key(photo, "companion_path") and bool(photo["companion_path"])
        if (
            not has_companion
            and _is_noop_adjustment(output_offset, photo_shift, photo)
        ):
            skipped += 1
            shifts_used.append(photo_shift)
            if progress_callback:
                progress_callback(index, total, photo["filename"])
            continue

        try:
            verified.extend(_write_capture_time(
                db, exiftool, photo, paths, catalog_paths, (photo_shift, output_offset), nas))
            written += 1
            shifts_used.append(photo_shift)
        except Exception as exc:  # broad: per-photo boundary; an unexpected error fails only this photo and is listed
            expected = isinstance(exc, (subprocess.TimeoutExpired, RuntimeError, OSError, ValueError, sqlite3.Error))
            log.warning("Capture-time adjustment failed for photo %s: %s", photo["id"], exc, exc_info=not expected)
            failed += 1
            recovery_files |= _left_backup(paths, nas)
            failures.append({"photo_id": photo["id"], "filename": photo["filename"], "error": str(exc)})
        if progress_callback:
            progress_callback(index, total, photo["filename"])

    # ExifTool has exited and the last catalog write is committed/rolled back.
    # Retain completed work if cancellation arrives while this checkpoint parks.
    cancelled = bool(cancel_check and cancel_check()) or written + skipped + failed != total
    summary = _capture_time_summary(
        written, skipped, failed, failures, shifts_used, target_offset_str,
    )
    _finish_backups(summary, verified, keep_backups, cancelled, cancel_check, recovery_files)
    return {**summary, **(nas.report() if nas is not None else {})}
