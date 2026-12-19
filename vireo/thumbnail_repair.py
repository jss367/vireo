"""Replace thumbnails of unedited RAW photos that show a working copy.

A RAW's working copy is the highlight-preserving decode: no camera tone
curve, so it is far darker than the embedded camera JPEG that previews and
the full-size view show. A thumbnail rendered from it makes a well-exposed
photo look underexposed in every grid. ``thumbnails`` renders unedited RAWs
from the original and stamps a thumbnail that had to fall back to the
working copy (``STAND_IN_STAMP``); this pass renders those again once the
original can be read.

Thumbnails written before the stamps existed are recognized two ways. One
that inherited the ``vireo-frame:`` comment of its working copy is a
stand-in. An unstamped one says nothing about its source, and its working
copy may be long evicted, so the pass asks the originals: thumbnails of one
folder at one size were written by one generator, so it renders a few of
each such group from their originals and compares. When a sample differs
from the thumbnail on disk, every thumbnail of the group is compared and the
differing ones are replaced.

The pass runs at startup while a disconnected drive keeps it from finishing
(``STARTUP_PASS_LIMIT`` passes at most), and with each explicit thumbnail
recheck, which also compares again the groups no original could be read for.
"""

import contextlib
import itertools
import json
import logging
import math
import os
import threading
import time
from collections import Counter, defaultdict

from file_replace import replace_file
from image_loader import RAW_EXTENSIONS, capture_load_errors
from PIL import Image, ImageChops, ImageStat
from render_source import camera_rendering_source, record_working_copy_failure
from thumbnails import (
    STAND_IN_STAMP,
    generate_thumbnail,
    is_stand_in_stamp,
)
from volume_reachability import (
    STALLED_READ_SECONDS,
    VolumeReachability,
    is_offline_error,
)

log = logging.getLogger(__name__)

# Mean absolute difference, in 8-bit levels of a 16x16 luminance reduction,
# under which two thumbnails are the same picture. Two renders of one camera
# JPEG differ by resampling and compression only (under 5 levels on a
# 1,700-photo sample); a working copy differs from the camera rendering of
# the same RAW by more than 20.
MATCH_TOLERANCE = 6.0
_SIGNATURE_EDGE = 16

# Originals read to judge one group of unstamped thumbnails: this many, plus
# one for every ``SAMPLE_EVERY`` thumbnails beyond that.
SAMPLE_MINIMUM = 3
SAMPLE_EVERY = 100

# ``db_meta`` record of the finished passes. Unset until one finishes, then
# ``_PASS_DONE`` once every group has been compared and no stand-in waits for
# a disconnected drive, else JSON with the count of finished passes, the
# folders whose groups still have to be compared, and whether any of it waits
# for a drive. The startup pass runs only while something waits for a drive
# and stops after ``STARTUP_PASS_LIMIT`` passes; an explicit recheck always
# runs and compares the recorded folders again.
PASS_KEY = "thumbnail_stand_in_pass"
_PASS_DONE = "done"
STARTUP_PASS_LIMIT = 3

# Held for a whole pass. The startup job and an explicit recheck are separate
# jobs that can overlap; two passes would publish and delete each other's
# scratch renders and overwrite each other's record, and the second would
# only repeat the first's reads.
_PASS_LOCK = threading.Lock()

# Why a render from the original left the thumbnail in place.
_RENDERED = "rendered"
_WAITING = "waiting"
_MISSING = "missing"
_UNDECODABLE = "undecodable"
_CHANGED = "changed"


def _signature(path):
    with Image.open(path) as image:
        image.draft("L", (_SIGNATURE_EDGE * 4, _SIGNATURE_EDGE * 4))
        return image.convert("L").resize(
            (_SIGNATURE_EDGE, _SIGNATURE_EDGE), Image.Resampling.BOX,
        )


def same_picture(first_path, second_path):
    """Whether two thumbnail files show the same pixels."""
    try:
        difference = ImageChops.difference(
            _signature(first_path), _signature(second_path),
        )
    except (OSError, ValueError):
        return False
    return ImageStat.Stat(difference).mean[0] < MATCH_TOLERANCE


def sample_rows(rows):
    """The rows whose originals are read to judge a group, spread evenly."""
    count = max(SAMPLE_MINIMUM, math.ceil(len(rows) / SAMPLE_EVERY))
    if count >= len(rows):
        return list(rows)
    step = (len(rows) - 1) / (count - 1)
    return [rows[round(index * step)] for index in range(count)]


def _pass_record(db):
    """``(finished passes, folder ids still to compare, waits for a drive)``.

    The folder ids are ``None`` before the first finished pass, when every
    folder is still to compare, and empty once every group has been compared.
    """
    value = db.meta.get(PASS_KEY)
    if value is None:
        return 0, None, True
    if value == _PASS_DONE:
        return 0, set(), False
    try:
        record = json.loads(value)
        return (
            int(record["passes"]),
            {int(folder) for folder in record["folders"]},
            bool(record["waiting"]),
        )
    except (ValueError, TypeError, KeyError):
        return 0, None, True


def startup_pass_due(db):
    """Whether the next startup should run the pass on its own.

    Only a disconnected drive is worth another launch: a missing or damaged
    original gives the same answer every time, so the groups it left
    uncompared wait for an explicit recheck.
    """
    passes, _folders, waiting = _pass_record(db)
    return waiting and passes < STARTUP_PASS_LIMIT


def _is_read_failure(exc):
    """A swallowed decode error that says the bytes could not be read."""
    return is_offline_error(exc) or type(exc).__name__ == "LibRawIOError"


class _StandInPass:
    """One pass over the catalog's unedited RAW thumbnails."""

    def __init__(self, db, cache_dir, vireo_dir, size, quality):
        self.db = db
        self.cache_dir = cache_dir
        self.vireo_dir = vireo_dir
        self.size = size
        self.quality = quality
        self.reachability = VolumeReachability()
        # Mount roots a read failed on during this pass. Their photos wait
        # for a later pass instead of each holding a read for its timeout.
        self.unreadable_roots = set()
        self.checked = 0
        self.settled = 0
        self.replaced = 0
        # Stand-ins left in place, by why the original gave no rendering.
        self.left = Counter()
        # Unstamped thumbnails no original said anything about, the folders
        # of the groups left unjudged, and whether a drive that stopped
        # answering is why one of those groups is unjudged.
        self.unverified = 0
        self.uncompared_folders = set()
        self.group_waiting = False
        # Whether a thumbnail stamped during this pass waits for a drive.
        self.stamped_waiting = False

    def _thumb_path(self, photo_id):
        return os.path.join(self.cache_dir, f"{photo_id}.jpg")

    def _scratch_path(self, photo_id):
        return os.path.join(self.cache_dir, f"{photo_id}_rerender.jpg")

    def _discard_scratch(self, photo_id):
        with contextlib.suppress(OSError):
            os.remove(self._scratch_path(photo_id))

    def _volume_answers(self, path):
        mount_root, reachable = self.reachability.check(path)
        return reachable and not (mount_root and mount_root in self.unreadable_roots)

    def _still_current(self, row):
        """Whether the catalog row is still this file and still unedited."""
        return self.db.caches.is_unedited_photo(
            row["id"], row["folder_id"], row["filename"],
        )

    def collect(self, rows, compare_folders, cancel_check):
        """Read each RAW thumbnail's stamp.

        Returns ``(stand_ins, groups)``: the rows whose thumbnail is stamped
        a stand-in, and the unstamped rows of the folders still to compare,
        grouped by folder and thumbnail size. ``None`` when cancelled.
        """
        stand_ins = []
        groups = defaultdict(list)
        for row in rows:
            if cancel_check is not None and cancel_check():
                return None
            if os.path.splitext(row["filename"])[1].lower() not in RAW_EXTENSIONS:
                continue
            try:
                with Image.open(self._thumb_path(row["id"])) as image:
                    stamp = image.info.get("comment")
                    edge = max(image.size)
            except (OSError, ValueError):
                continue
            self.checked += 1
            if is_stand_in_stamp(stamp if isinstance(stamp, bytes) else None):
                stand_ins.append(row)
            elif stamp is None and (
                compare_folders is None or row["folder_id"] in compare_folders
            ):
                groups[(row["folder_id"], edge)].append(row)
            else:
                self.settled += 1
        return stand_ins, groups

    def _render_camera(self, row):
        """Render the original into the scratch file; returns the outcome."""
        original = os.path.join(row["folder_path"], row["filename"])
        if not self._volume_answers(original):
            return _WAITING
        if not os.path.isfile(original):
            return _MISSING
        folders = {row["folder_id"]: row["folder_path"]}
        if camera_rendering_source(row, None, self.vireo_dir, folders) is None:
            # The RAW already failed to decode at its current mtime.
            return _UNDECODABLE
        if not self._still_current(row):
            return _CHANGED
        self._discard_scratch(row["id"])
        started = time.monotonic()
        with capture_load_errors() as load_errors:
            try:
                rendered = generate_thumbnail(
                    row["id"], original, self.cache_dir, size=self.size,
                    quality=self.quality,
                    cache_name=os.path.basename(self._scratch_path(row["id"])),
                )
            except (OSError, ValueError) as exc:
                log.warning(
                    "Could not render the original of photo %s for its thumbnail",
                    row["id"], exc_info=True,
                )
                load_errors.append(exc)
                rendered = None
        elapsed = time.monotonic() - started
        if rendered:
            return _RENDERED
        if self._volume_stopped_answering(original, elapsed, load_errors):
            return _WAITING
        # The marker keeps later passes from repeating the decode for a day.
        record_working_copy_failure(self.db, row, original)
        return _UNDECODABLE

    def _volume_stopped_answering(self, original, elapsed, load_errors):
        """Whether a failed read shows an outage; its volume is then set aside.

        libraw reports every failed read as ``LibRawIOError``, a truncated
        file on a healthy volume included, so the error alone is not an
        outage: treating it as one would keep every other original of the
        volume from being read. A damaged file fails as soon as its bad
        bytes are read, while an outage holds the read for the client's
        timeout or leaves the mount failing a fresh probe.
        """
        if not any(_is_read_failure(exc) for exc in load_errors):
            return False
        probed_root, reachable = VolumeReachability().check(original)
        if not probed_root or (reachable and elapsed < STALLED_READ_SECONDS):
            return False
        # The cached gate may name the volume by another of its roots.
        self.unreadable_roots.update(
            root for root in (probed_root, self.reachability.check(original)[0])
            if root
        )
        return True

    def _publish(self, row):
        """Move the scratch render over the photo's thumbnail.

        The rows were listed when the pass began. A photo deleted since may
        have given its id to another file, and one edited since has a
        thumbnail of its edit, so the row is checked before the publish and
        again after it; a thumbnail published for a row that changed in
        between is removed and regenerates when opened.
        """
        if not self._still_current(row):
            self._discard_scratch(row["id"])
            return False
        thumb_path = self._thumb_path(row["id"])
        replace_file(self._scratch_path(row["id"]), thumb_path)
        if not self._still_current(row):
            with contextlib.suppress(OSError):
                os.remove(thumb_path)
            return False
        self.replaced += 1
        return True

    def _stamp_in_place(self, row):
        """Stamp an unstamped thumbnail a stand-in, so a later pass renders it."""
        thumb_path = self._thumb_path(row["id"])
        scratch_path = self._scratch_path(row["id"])
        try:
            with Image.open(thumb_path) as image:
                image.save(scratch_path, "JPEG", quality="keep", comment=STAND_IN_STAMP)
            if self._still_current(row):
                replace_file(scratch_path, thumb_path)
        except (OSError, ValueError):
            log.warning(
                "Could not stamp the stand-in thumbnail of photo %s",
                row["id"], exc_info=True,
            )
        finally:
            self._discard_scratch(row["id"])

    def replace(self, row):
        """Render a stamped stand-in thumbnail again from its original."""
        outcome = self._render_camera(row)
        if outcome == _RENDERED:
            self._publish(row)
        elif outcome != _CHANGED:
            self.left[outcome] += 1
        self.settled += 1

    def _compare(self, row):
        """Compare one unstamped thumbnail with its original's rendering.

        Returns True when they differ (the render is then published), False
        when they match, and the outcome name when the original gave none.
        """
        outcome = self._render_camera(row)
        if outcome != _RENDERED:
            return outcome
        if same_picture(self._thumb_path(row["id"]), self._scratch_path(row["id"])):
            self._discard_scratch(row["id"])
            return False
        self._publish(row)
        return True

    def _sample_verdicts(self, rows, cancel_check):
        """Compare originals of a group until enough of them answer.

        The evenly spaced samples come first. One whose original is missing
        or does not decode says nothing about the group, so the other rows
        stand in for it: a group goes unjudged only when none of its
        originals gives a rendering. Stops at the first thumbnail that
        differs and at a drive that stopped answering. Returns the verdicts
        by photo id, ``None`` when cancelled.
        """
        samples = sample_rows(rows)
        sampled = {row["id"] for row in samples}
        verdicts = {}
        matched = 0
        for row in itertools.chain(
            samples, (row for row in rows if row["id"] not in sampled),
        ):
            if cancel_check is not None and cancel_check():
                return None
            verdict = verdicts[row["id"]] = self._compare(row)
            if verdict is True or verdict == _WAITING:
                break
            matched += verdict is False
            if matched == len(samples):
                break
        return verdicts

    def compare_group(self, rows, cancel_check):
        """Judge one group of unstamped thumbnails by a few of its originals.

        When a sample differs from its thumbnail, every thumbnail of the
        group is compared and the differing ones are replaced. Returns False
        when cancelled before the group was settled.
        """
        verdicts = self._sample_verdicts(rows, cancel_check)
        if verdicts is None:
            return False
        holds_stand_ins = True in verdicts.values()
        if holds_stand_ins:
            for row in rows:
                if row["id"] in verdicts:
                    continue
                if cancel_check is not None and cancel_check():
                    return False
                verdicts[row["id"]] = self._compare(row)
        unread = [row for row in rows if verdicts.get(row["id"]) not in (True, False)]
        waiting = _WAITING in verdicts.values()
        if holds_stand_ins:
            # Nothing says what these show, but their group holds stand-ins:
            # the stamp makes the next pass render them once they can be read.
            self.unverified += len(unread)
            self.stamped_waiting = self.stamped_waiting or waiting
            for row in unread:
                if cancel_check is not None and cancel_check():
                    return False
                if verdicts[row["id"]] != _CHANGED:
                    self._stamp_in_place(row)
        elif waiting or False not in verdicts.values():
            # The drive stopped answering before enough originals did, or no
            # original of the group gives a rendering. A later pass compares
            # the folder again.
            self.unverified += sum(
                1 for row in rows if verdicts.get(row["id"]) is not False
            )
            self.uncompared_folders.add(rows[0]["folder_id"])
            self.group_waiting = self.group_waiting or waiting
        self.settled += len(rows)
        return True

    def waits_for_a_drive(self):
        """Whether a later pass could do more once a drive is connected."""
        return bool(
            self.left[_WAITING] or self.stamped_waiting or self.group_waiting
        )

    def result(self, cancelled):
        left = sum(self.left.values())
        parts = [f"Checked {self.checked:,} RAW thumbnails"]
        if self.replaced:
            parts.append(f"re-rendered {self.replaced:,} from the camera image")
        for outcome, reason in (
            (_WAITING, "their drive is not connected"),
            (_MISSING, "the original file is missing"),
            (_UNDECODABLE, "the original could not be decoded"),
        ):
            if self.left[outcome]:
                parts.append(
                    f"{self.left[outcome]:,} still show the darker working copy "
                    f"because {reason}"
                )
        if self.unverified:
            parts.append(
                f"{self.unverified:,} older thumbnails could not be compared "
                "with their originals, which could not be read"
            )
        if left or self.unverified:
            parts.append("Recheck thumbnails on the Storage page tries those again")
        if cancelled:
            parts.append("stopped before the rest were checked")
        elif not (self.replaced or left or self.unverified):
            parts.append("none show a working copy in place of the camera image")
        return {
            "checked": self.checked,
            "replaced": self.replaced,
            "waiting": self.left[_WAITING],
            "missing": self.left[_MISSING],
            "undecodable": self.left[_UNDECODABLE],
            "unverified": self.unverified,
            "cancelled": cancelled,
            "busy": False,
            "noop": not (self.replaced or cancelled),
            "summary": "; ".join(parts),
        }


def _run(run, rows, compare_folders, progress_callback, cancel_check):
    """Drive one pass; returns False when it was cancelled."""
    collected = run.collect(rows, compare_folders, cancel_check)
    if collected is None:
        return False
    stand_ins, groups = collected

    def report():
        if progress_callback is not None:
            progress_callback(run.settled, run.checked, run.replaced)

    report()
    for row in stand_ins:
        if cancel_check is not None and cancel_check():
            return False
        run.replace(row)
        report()
    for group in groups.values():
        if not run.compare_group(group, cancel_check):
            return False
        report()
    return True


def replace_stand_in_thumbnails(
    db, cache_dir, vireo_dir, *, size, quality, progress_callback=None,
    cancel_check=None,
):
    """Render stand-in thumbnails of unedited RAWs again from their originals.

    Catalog-wide. Returns the counts and a summary. ``progress_callback``
    receives ``(settled, checked, replaced)`` thumbnail counts. A finished
    pass records in ``db_meta`` the folders it could not compare and whether
    anything waits for a disconnected drive; a cancelled pass records
    nothing, so the next one starts over. One pass runs at a time: a call
    made while another job's pass is running does nothing and says so
    (``busy``).
    """
    if not _PASS_LOCK.acquire(blocking=False):
        result = _StandInPass(db, cache_dir, vireo_dir, size, quality).result(False)
        result.update(
            busy=True,
            summary="Another job is already checking RAW thumbnails against "
                    "the camera image; its result covers them",
        )
        return result
    try:
        return _run_pass(
            _StandInPass(db, cache_dir, vireo_dir, size, quality),
            progress_callback, cancel_check,
        )
    finally:
        _PASS_LOCK.release()


def _run_pass(run, progress_callback, cancel_check):
    db = run.db
    passes, compare_folders, _waiting = _pass_record(db)
    finished = _run(
        run, db.caches.unedited_thumbnail_rows(), compare_folders,
        progress_callback, cancel_check,
    )
    if finished:
        record = _PASS_DONE
        waiting = run.waits_for_a_drive()
        if waiting or run.uncompared_folders:
            record = json.dumps({
                "passes": passes + 1,
                "folders": sorted(run.uncompared_folders),
                "waiting": waiting,
            })
        with db.transaction():
            db.meta.set(PASS_KEY, record)
    result = run.result(not finished)
    log.info("Stand-in thumbnail pass: %s", result["summary"])
    return result
