"""Randomized sequences of the operations that touch users' original photos.

Every other file-safety test in the suite is a hand-written scenario that pins
one bug somebody already found. This module instead lets Hypothesis drive
random sequences of the real operations against a scratch filesystem and a
scratch catalog, and after every step checks the promises a photo library has
to keep no matter what order things happen in:

1. **No photo copy is lost.** Each image copy on disk before a step remains
   somewhere afterwards (library, card, user folder or Trash), unless that
   step permanently deleted that copy or a merge deliberately consolidated it
   into an existing, byte-verified identical file. Other copies count separately.
2. **No file is silently overwritten.** A path that held an image before a
   step and still exists afterwards holds the same bytes.
3. **The catalog tells the truth.** Every photo row points at a file that
   exists, whose bytes match the row's recorded hash, and no two rows claim
   the same file.
4. **A finished import catalogs the whole card.** After an import that
   reports no failures and was not interrupted, every image on that card is
   represented by a catalog row whose file has the same bytes.
5. **No photo drops out of a workspace.** A photo a workspace could see
   before a step is still visible to it afterwards, unless the step deleted
   the photo. (Moves rewrite folder links; this is where that goes wrong.)
6. **A scan catalogs the whole folder, and a second scan changes nothing.**
   After scanning the user's own folder every image in it is a photo row or
   the companion JPEG of a RAW row beside it, whose stored identity matches
   the JPEG's bytes. Scanning again at once inserts, merges and deletes no
   rows: a RAW's companion is not re-imported and merged back every time.
7. **No collection names a photo that does not exist.** A collection built
   from the ids a scan reported (as the pipeline and import-in-place build
   theirs) holds only live photos, and no step leaves an id behind in any
   collection, including one of hand-picked photos that a delete, an
   archive merge or a pairing merge later removes: SQLite gives a freed id
   to the next photo, which would then join that collection.

Imports are interrupted two ways: a cancel, which the job handles, and a
crash, where an exception escapes mid-batch the way a killed process stops
mid-batch, after some files have landed and before they are cataloged.

When a sequence breaks one of these, Hypothesis shrinks it to the shortest
sequence that still fails and prints it as Python calls, which can be pasted
in as an ordinary regression test.

Budgets: the default profile (40 sequences of up to 15 steps) takes seconds
and is derandomized, so a red PR run reproduces locally with the same
command.
``VIREO_INVARIANTS_PROFILE=nightly`` runs a much larger random search; see
``.github/workflows/photo-safety-nightly.yml``.

What is stubbed, and why:

- ExifTool: tests must not depend on it (CI has none). Images carry their
  capture time in Pillow-written EXIF, which is what the import's duplicate
  gate and folder planning read first.
- Trash: the real helper uses send2trash / Finder and would touch the
  machine's actual Trash. The stub moves files into a scratch ``trash/``
  directory, which counts as "still on disk" for invariant 1.
- Nothing else. Copies, verification, moves (including the real rsync when
  it is installed), scans and catalog writes are the production code.
"""

import hashlib
import json
import os
import random
import shutil
import sys
import tempfile
from collections import Counter
from datetime import datetime, timedelta
from pathlib import Path

import pytest
from library_setup import unlink_library_folders

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from hypothesis import HealthCheck, event, settings  # noqa: E402
from hypothesis import strategies as st  # noqa: E402
from hypothesis.stateful import (  # noqa: E402
    RuleBasedStateMachine,
    initialize,
    invariant,
    precondition,
    rule,
)
from PIL import ExifTags, Image  # noqa: E402
from scanner import ScanHooks, ScanOptions  # noqa: E402
from services import photo_ingest, workspace_folders

IMAGE_EXTENSIONS = (".jpg", ".jpeg")
# RAW+JPEG shooting puts IMG.cr3 beside IMG.jpg; a scan pairs them into one
# photo whose row is the RAW and whose companion_path is the JPEG.
RAW_EXTENSION = ".cr3"
ORIGINAL_EXTENSIONS = (*IMAGE_EXTENSIONS, RAW_EXTENSION)
CARDS = ("card_a", "card_b")
# A small name pool on purpose: different photos sharing a camera filename is
# the everyday case that collision handling exists for.
CAMERA_NAMES = tuple(f"DSC_{i:04d}.jpg" for i in range(1, 7))
# Capture days spread photos over a few destination folders.
CAPTURE_DAYS = (
    datetime(2026, 5, 1, 9, 0, 0),
    datetime(2026, 5, 2, 9, 0, 0),
    datetime(2026, 6, 15, 9, 0, 0),
)

settings.register_profile(
    "pr",
    max_examples=40,
    stateful_step_count=15,
    deadline=None,
    derandomize=True,
    suppress_health_check=[HealthCheck.too_slow, HealthCheck.data_too_large],
    print_blob=True,
)
settings.register_profile(
    "nightly",
    max_examples=200,
    stateful_step_count=30,
    deadline=None,
    suppress_health_check=[HealthCheck.too_slow, HealthCheck.data_too_large],
    print_blob=True,
)
PROFILE = os.environ.get("VIREO_INVARIANTS_PROFILE", "pr")


def _sha256(path):
    h = hashlib.sha256()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def _flip_last_byte(path):
    """Change a file's bytes in place without changing its size."""
    with open(path, "r+b") as handle:
        handle.seek(-1, os.SEEK_END)
        last = handle.read(1)
        handle.seek(-1, os.SEEK_END)
        handle.write(bytes([last[0] ^ 0xFF]))


def _error_kind(error):
    """An operation's error message with paths and numbers stripped, for events."""
    import re

    text = error.get("error") if isinstance(error, dict) else str(error)
    text = re.sub(r"/[^\s'\"]+", "<path>", str(text))
    return re.sub(r"\d+", "N", text)[:120]


def _write_photo(path, seed, captured_at):
    """A small JPEG whose bytes are unique to ``seed``, with EXIF capture time."""
    rng = random.Random(seed)
    img = Image.new("RGB", (24, 24))
    img.putdata([
        (rng.randrange(256), rng.randrange(256), rng.randrange(256))
        for _ in range(24 * 24)
    ])
    exif = img.getexif()
    exif[ExifTags.Base.DateTimeOriginal] = captured_at.strftime("%Y:%m:%d %H:%M:%S")
    os.makedirs(os.path.dirname(path), exist_ok=True)
    img.save(path, exif=exif, quality=90)
    ts = captured_at.timestamp()
    os.utime(path, (ts, ts))


def _write_raw(path, seed, captured_at):
    """Bytes unique to ``seed`` under a RAW extension (no decoder reads them)."""
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "wb") as handle:
        handle.write(b"RAW" + seed.to_bytes(4, "big") * 64)
    ts = captured_at.timestamp()
    os.utime(path, (ts, ts))


def _fixture_visibility_view(conn):
    conn.execute("CREATE VIEW photo_workspace_visibility AS "
                 "SELECT p.id AS photo_id, p.folder_id, wf.workspace_id FROM photos p "
                 "JOIN workspace_folders wf ON wf.folder_id = p.folder_id")


class _SimulatedCrash(BaseException):
    """Stands in for the process dying. ``BaseException`` so the import's own
    ``except Exception`` cleanup cannot catch it, as it could not catch a kill."""


class _Runner:
    """JobRunner stand-in.

    ``cancel_after`` progress events cancels the job; ``crash_after`` progress
    events raises ``_SimulatedCrash`` out of the job instead.
    """

    def __init__(self, cancel_after=None, crash_after=None):
        self.cancel_after = cancel_after
        self.crash_after = crash_after
        self.progress_events = 0
        self.cancelled = set()

    def push_event(self, job_id, event_type, data):
        if event_type == "progress":
            self.progress_events += 1
            if self.crash_after is not None and self.progress_events >= self.crash_after:
                raise _SimulatedCrash()
            if self.cancel_after is not None and self.progress_events >= self.cancel_after:
                self.cancelled.add(job_id)

    def set_steps(self, job_id, steps):
        pass

    def update_step(self, job_id, step_id, **kwargs):
        pass

    def is_cancelled(self, job_id):
        return job_id in self.cancelled

    def cancellation_requested(self, job_id):
        return job_id in self.cancelled

    def pause_requested(self, job_id):
        return False

    def wait_if_paused(self, job_id, *, publish_paused=False):
        return job_id in self.cancelled

    def pause_elapsed_seconds(self, job_id):
        # Never pauses; the import subtracts this from its phase timings.
        return 0.0

    def checkpoint_live_jobs(self):
        return 0

    def flush_partial_result(self, job, cancel_check=None):
        return True


class PhotoSafetyMachine(RuleBasedStateMachine):
    """One scratch library per example; rules are the user-visible operations."""

    def __init__(self):
        super().__init__()
        import metadata
        import scanner

        # No ExifTool (see the module docstring). Patched per example and
        # restored in teardown, since this runs as a unittest TestCase.
        self._restore = [
            (scanner.scan_run, "extract_metadata", scanner.scan_run.extract_metadata),
            (metadata, "extract_metadata", metadata.extract_metadata),
        ]
        for module, name, _ in self._restore:
            setattr(module, name, lambda *a, **k: {})
        # Resolved, because the catalog stores resolved folder paths (macOS
        # temp dirs live under /var -> /private/var).
        self.root = os.path.realpath(tempfile.mkdtemp(prefix="vireo-invariants-"))
        self.cards = {name: os.path.join(self.root, "cards", name) for name in CARDS}
        self.library = os.path.join(self.root, "library")
        self.own_folder = os.path.join(self.root, "own", "shoot")
        self.moved = os.path.join(self.root, "moved")
        self.trash = os.path.join(self.root, "trash")
        self.thumbs = os.path.join(self.root, "thumbs")
        for path in (*self.cards.values(), self.library, self.own_folder,
                     self.moved, self.trash, self.thumbs):
            os.makedirs(path, exist_ok=True)
        self.db_path = os.path.join(self.root, "catalog.db")

        from db import Database

        self.db = Database(self.db_path)
        self.ws_id = self.db.catalog_key
        self.next_seed = 0
        self.next_job = 0
        self.capture_offset = 0
        # Number of copies of each digest a permanent delete may remove.
        self.allowed_to_vanish = Counter()
        self.snapshot = self._disk_snapshot()
        self.visibility = self._workspace_visibility()
        self.allowed_catalog_deletions = set()

    def teardown(self):
        try:
            self.db.close()
        finally:
            for module, name, original in self._restore:
                setattr(module, name, original)
            shutil.rmtree(self.root, ignore_errors=True)

    # -- helpers -------------------------------------------------------------

    def _new_capture_time(self, day_index):
        # Unique to the second, so the import's metadata-first duplicate gate
        # (filename, size, capture time) never matches two different photos.
        self.capture_offset += 1
        return CAPTURE_DAYS[day_index] + timedelta(seconds=self.capture_offset)

    def _disk_snapshot(self):
        """``{path: sha256}`` for every image under the scratch root."""
        found = {}
        for dirpath, dirnames, filenames in os.walk(self.root):
            dirnames[:] = [d for d in dirnames if d != "thumbs" and not d.startswith(".")]
            for name in filenames:
                if name.lower().endswith(ORIGINAL_EXTENSIONS):
                    path = os.path.join(dirpath, name)
                    found[path] = _sha256(path)
        return found

    def _catalog_rows(self):
        return [
            dict(r) for r in self.db.conn.execute(
                "SELECT p.id, p.filename, p.file_hash, f.path AS folder_path "
                "FROM photos p JOIN folders f ON f.id = p.folder_id"
            )
        ]

    def _visible_photo_ids(self):
        """Photos the active workspace can see: the only ones its routes act on."""
        return [
            r[0] for r in self.db.conn.execute(
                "SELECT p.id FROM photos p JOIN photo_workspace_visibility wf "
                "ON wf.photo_id = p.id AND wf.workspace_id = ? ORDER BY p.id",
                (self.ws_id,),
            )
        ]

    def _job(self):
        self.next_job += 1
        return {
            "id": f"import-{self.next_job}",
            "type": "import",
            "status": "running",
            "progress": {"current": 0, "total": 0, "current_file": ""},
            "result": None,
            "errors": [],
            "config": {},
            "workspace_id": self.ws_id,
        }

    def _card_images(self, card):
        return sorted(
            n for n in os.listdir(self.cards[card])
            if n.lower().endswith(IMAGE_EXTENSIONS)
        )

    def _loaded_cards(self):
        return [card for card in CARDS if self._card_images(card)]

    def _workspace_visibility(self):
        """``{photo_id: {workspace ids that can see it}}``."""
        visible = {}
        for row in self.db.conn.execute(
            "SELECT p.id, wf.workspace_id FROM photos p "
            "LEFT JOIN photo_workspace_visibility wf ON wf.photo_id = p.id"
        ):
            workspaces = visible.setdefault(row[0], set())
            if row[1] is not None:
                workspaces.add(row[1])
        return visible

    def _folder_workspace_links(self):
        linked = {}
        for path, workspace in self.db.conn.execute(
            "SELECT f.path, wf.workspace_id FROM folders f "
            "JOIN workspace_visible_folders wf ON wf.folder_id = f.id"
        ):
            linked.setdefault(os.path.normcase(path), set()).add(workspace)
        return linked

    def _photo_folders(self):
        """Folders with photos that the active workspace can see."""
        return [
            dict(r) for r in self.db.conn.execute(
                "SELECT f.id, f.path FROM folders f "
                "JOIN workspace_visible_folders wf ON wf.folder_id = f.id AND wf.workspace_id = ? "
                "WHERE EXISTS (SELECT 1 FROM photos WHERE folder_id = f.id) "
                "ORDER BY f.id",
                (self.ws_id,),
            )
        ]

    def _has_visible_photos(self):
        return bool(self._visible_photo_ids())

    def _card_roots(self):
        """Resolved card source directories whose bytes are not library copies."""
        return tuple(
            os.path.normcase(os.path.realpath(p))
            for p in getattr(self, "cards", {}).values()
        )

    @staticmethod
    def _path_under_any_root(path, roots):
        resolved = os.path.normcase(os.path.realpath(path))
        for root in roots:
            try:
                if os.path.commonpath((resolved, root)) == root:
                    return True
            except ValueError:  # Different Windows drives cannot share a root.
                continue
        return False

    def _cataloged_hashes(self):
        hashes = set()
        visible = set(self._visible_photo_ids())
        card_roots = self._card_roots()
        for row in self._catalog_rows():
            if row["id"] not in visible:
                continue
            path = os.path.join(row["folder_path"], row["filename"])
            if self._path_under_any_root(path, card_roots):
                continue
            if os.path.isfile(path):
                hashes.add(_sha256(path))
        return hashes

    def _cataloged_hashes_outside_active(self):
        """Hashes present in the catalog but invisible to the active workspace."""
        hashes = set()
        visible = set(self._visible_photo_ids())
        card_roots = self._card_roots()
        for row in self._catalog_rows():
            if row["id"] in visible:
                continue
            path = os.path.join(row["folder_path"], row["filename"])
            if self._path_under_any_root(path, card_roots):
                continue
            if os.path.isfile(path):
                hashes.add(_sha256(path))
        return hashes

    def _deleter(self):
        from fake_trash import FakeTrash
        from services.photo_deletion import PhotoDeletion

        # The machine's own Trash folder stands in for the OS Trash; the
        # mount-identity checks permanent delete makes stay real.
        trash = FakeTrash()
        trash.handle_trash(self._trash_paths)
        return PhotoDeletion({"THUMB_CACHE_DIR": self.thumbs}, trash=trash)

    def _trash_paths(self, filepaths, progress_callback=None, already_missing_out=None,
                     **_kwargs):
        moved, successful, failures = 0, set(), []
        for path in dict.fromkeys(filepaths):
            if not os.path.exists(path):
                successful.add(path)
                if already_missing_out is not None:
                    already_missing_out.add(path)
                continue
            target = os.path.join(self.trash, f"{len(os.listdir(self.trash))}-{os.path.basename(path)}")
            shutil.move(path, target)
            moved += 1
            successful.add(path)
        return moved, successful, failures

    # -- environment: new photos appear --------------------------------------

    @initialize(
        names=st.lists(st.sampled_from(CAMERA_NAMES), min_size=1, max_size=4),
        day=st.integers(0, len(CAPTURE_DAYS) - 1),
    )
    def first_shoot(self, names, day):
        self.shoot_onto_card(CARDS[0], names, day)

    @rule(
        card=st.sampled_from(CARDS),
        names=st.lists(st.sampled_from(CAMERA_NAMES), min_size=1, max_size=3),
        day=st.integers(0, len(CAPTURE_DAYS) - 1),
    )
    def shoot_onto_card(self, card, names, day):
        """New photos land on a card; a reused name means a different photo
        replaces the card file, as when a card is formatted and reshot."""
        for name in dict.fromkeys(names):
            self.next_seed += 1
            _write_photo(os.path.join(self.cards[card], name), self.next_seed,
                         self._new_capture_time(day))
        # Replacing a file on the card is the user's action, not Vireo's.
        self.snapshot = self._disk_snapshot()

    @rule(data=st.data(), change=st.sampled_from(("none", "backup", "corrected")))
    def clean_up_capture_time_backups(self, data, change):
        """Cleanup may remove only the verified backup, while both identities still match."""
        from pathlib import Path
        from unittest.mock import patch

        import capture_time_verification as verify
        from capture_time_shift import Shift

        photos = list(self._disk_snapshot())
        if not photos:
            return
        source = Path(data.draw(st.sampled_from(sorted(photos))))
        with tempfile.TemporaryDirectory(dir=self.root) as directory:
            photo = Path(directory) / source.name
            shutil.copyfile(source, photo)
            fields = {"File:ImageDataHash": _sha256(photo), "ExifIFD:DateTimeOriginal": "2026:01:01 00:00:00"}
            shifted = {**fields, "ExifIFD:DateTimeOriginal": "2026:01:01 01:00:00"}
            with patch.object(verify, "_read_evidence", side_effect=[fields, shifted]):
                original = verify.preflight("exiftool", str(photo))
                backup = Path(original.backup)
                photo.rename(backup)
                shutil.copyfile(backup, photo)
                checked = verify.verify("exiftool", original, Shift.same(60, None))
            if change != "none":
                (backup if change == "backup" else photo).write_bytes(b"unrelated replacement file")
            before = _sha256(photo)
            removed, error = verify.remove_verified_backups([checked])
            assert removed == int(change == "none")
            assert bool(error) == backup.exists() == (change != "none")
            assert _sha256(photo) == before

    @precondition(lambda self: sys.platform != "win32")
    @rule(data=st.data(), change=st.sampled_from(("none", "photo", "backup", "changes")))
    def rewrite_photo_on_the_nas(self, data, change):
        """The NAS replaces a photo only with the verified bytes, and keeps the original."""
        from fake_nas import write_fake_ssh
        from file_delta import describe_changes
        from import_job.remote_view import RemoteDestination

        photos = list(self._disk_snapshot())
        if not photos:
            return
        source = Path(data.draw(st.sampled_from(sorted(photos))))
        with tempfile.TemporaryDirectory(dir=self.root) as directory:
            photo, backup = Path(directory, source.name), Path(directory, source.name + "_original")
            shutil.copyfile(source, photo)
            original = photo.read_bytes()
            corrected = original[:40] + b"corrected time" + original[50:]
            pieces = describe_changes(original, corrected)
            before = _sha256(photo)
            if change == "photo":
                photo.write_bytes(b"edited since it was read")
            elif change == "backup":
                backup.write_bytes(b"an earlier backup")
            elif change == "changes":
                pieces = [*pieces, b"damaged in transit"]
            found = {path: path.read_bytes() for path in Path(directory).iterdir()}
            nas = RemoteDestination(
                {"host": "nas", "user": "me", "port": 22, "ssh_bin": write_fake_ssh(Path(self.root))},
                remote_root=directory, mount_root=directory)
            try:
                nas.rewrite(str(photo), str(backup), pieces,
                            before=before, after=hashlib.sha256(corrected).hexdigest())
                found = {photo: corrected, backup: original}
                assert change == "none"
            except OSError:
                assert change != "none"
            assert {path: path.read_bytes() for path in Path(directory).iterdir()} == found

    @rule(card=st.sampled_from(CARDS), content=st.binary(min_size=1, max_size=64))
    def copy_video_alongside_photos(self, card, content):
        """A same-name collision preserves both originals and all photo bytes."""
        from pathlib import Path
        from unittest.mock import patch

        from video_import import import_videos

        source = Path(self.cards[card], "clip.MOV")
        target = Path(self.library, "Videos", source.name)
        before = target.read_bytes() if target.exists() else content
        source.write_bytes(content)
        with patch("video_import.probe_video", return_value={}):
            result = import_videos(self.db, [self.cards[card]], self.library)
        assert bool(result["errors"]) == (before != content)
        assert target.read_bytes() == before
        assert source.read_bytes() == content

    @rule(card=st.sampled_from(CARDS), data=st.data())
    def copy_existing_photo_onto_card(self, card, data):
        """A byte-identical duplicate of a photo already on disk."""
        existing = sorted(
            p for p in self.snapshot
            if os.sep + "trash" + os.sep not in p
            and p.lower().endswith(IMAGE_EXTENSIONS)
        )
        if not existing:
            return
        source = data.draw(st.sampled_from(existing))
        name = f"COPY_{self.next_seed:04d}.jpg"
        self.next_seed += 1
        shutil.copy2(source, os.path.join(self.cards[card], name))
        self.snapshot = self._disk_snapshot()

    @rule(count=st.integers(1, 3), day=st.integers(0, len(CAPTURE_DAYS) - 1))
    def add_to_own_folder(self, count, day):
        for _ in range(count):
            self.next_seed += 1
            _write_photo(
                os.path.join(self.own_folder, f"IMG_{self.next_seed:04d}.jpg"),
                self.next_seed, self._new_capture_time(day),
            )
        self.snapshot = self._disk_snapshot()

    @rule(day=st.integers(0, len(CAPTURE_DAYS) - 1))
    def shoot_raw_plus_jpeg_into_own_folder(self, day):
        self.next_seed += 1
        captured_at = self._new_capture_time(day)
        stem = os.path.join(self.own_folder, f"RAW_{self.next_seed:04d}")
        _write_photo(stem + ".jpg", self.next_seed, captured_at)
        _write_raw(stem + RAW_EXTENSION, self.next_seed, captured_at)
        self.snapshot = self._disk_snapshot()

    def _lone_own_folder_jpegs(self):
        """Own-folder JPEG photos with no RAW file of the same stem beside them."""
        lone = []
        for row in self._catalog_rows():
            if os.path.normcase(row["folder_path"]) != os.path.normcase(self.own_folder):
                continue
            stem, ext = os.path.splitext(row["filename"])
            if ext.lower() not in IMAGE_EXTENSIONS:
                continue
            if not os.path.exists(os.path.join(self.own_folder, stem + RAW_EXTENSION)):
                lone.append(os.path.join(self.own_folder, row["filename"]))
        return sorted(lone)

    @precondition(lambda self: self._lone_own_folder_jpegs())
    @rule(data=st.data())
    def copy_the_raw_of_a_cataloged_jpeg(self, data):
        """The RAW of a JPEG Vireo already cataloged on its own arrives later
        (copied separately, or still copying when the folder was scanned)."""
        jpeg = data.draw(st.sampled_from(self._lone_own_folder_jpegs()))
        self.next_seed += 1
        captured_at = datetime.fromtimestamp(os.stat(jpeg).st_mtime)
        _write_raw(os.path.splitext(jpeg)[0] + RAW_EXTENSION, self.next_seed, captured_at)
        self.snapshot = self._disk_snapshot()

    def _paired_companion_paths(self):
        return sorted(
            path for path in (
                os.path.join(r[0], r[1]) for r in self.db.conn.execute(
                    "SELECT f.path, p.companion_path FROM photos p"
                    " JOIN folders f ON f.id = p.folder_id"
                    " WHERE p.companion_path IS NOT NULL"
                )
            )
            if os.path.isfile(path)
        )

    @precondition(lambda self: self._paired_companion_paths())
    @rule(data=st.data(), rewrite=st.booleans())
    def edit_a_companion_jpeg(self, data, rewrite):
        """An editor touches a paired JPEG, or saves new pixels over it."""
        path = data.draw(st.sampled_from(self._paired_companion_paths()))
        if rewrite:
            self.next_seed += 1
            _write_photo(path, self.next_seed, self._new_capture_time(0))
        else:
            later = os.stat(path).st_mtime + 60
            os.utime(path, (later, later))
        # Overwriting the file is the user's action, not Vireo's.
        self.snapshot = self._disk_snapshot()

    # -- Vireo operations ----------------------------------------------------

    def _run_import(self, card, runner):
        from import_job import ImportParams, run_import_job

        params = ImportParams(sources=[self.cards[card]], destination=self.library)
        result = run_import_job(self._job(), runner, self.db_path, self.ws_id, params)
        # The job writes through its own connection; end any transaction this
        # one holds so the checks below read what the job committed.
        self.db.conn.commit()
        return result

    @precondition(lambda self: self._loaded_cards())
    @rule(data=st.data())
    def import_card(self, data):
        card = data.draw(st.sampled_from(self._loaded_cards()), label="card")
        card_hashes = {
            _sha256(os.path.join(self.cards[card], n)) for n in self._card_images(card)
        }
        result = self._run_import(card, _Runner())
        event(f"import: copied={bool(result.get('copied'))} "
              f"failed={bool(result.get('failed'))} cancelled={bool(result.get('cancelled'))}")
        self._check_finished_import(result, card, card_hashes)

    def _check_finished_import(self, result, card, card_hashes):
        if not result.get("ok") or result.get("cancelled") or result.get("failed"):
            return
        missing = card_hashes - self._cataloged_hashes()
        assert not missing, (
            f"import of {card} reported success (copied={result.get('copied')}, "
            f"skipped={result.get('skipped_duplicate')}) but {len(missing)} of its photos "
            "are not visible in the library catalog"
        )

    @precondition(lambda self: self._loaded_cards())
    @rule(data=st.data(), crash_after=st.integers(1, 8))
    def import_card_crashes(self, data, crash_after):
        """The app dies part-way through an import; the next import resumes."""
        card = data.draw(st.sampled_from(self._loaded_cards()), label="card")
        try:
            self._run_import(card, _Runner(crash_after=crash_after))
        except _SimulatedCrash:
            event("import crashed mid-run")
            # A dead process releases its locks and drops its open
            # transaction; collect the job's abandoned connection.
            import gc

            gc.collect()
            self.db.conn.rollback()
        else:
            event("import finished before the crash point")

    @precondition(lambda self: self._loaded_cards())
    @rule(data=st.data(), cancel_after=st.integers(1, 6))
    def import_card_interrupted(self, data, cancel_after):
        """The user cancels (or the app stops) part-way through an import."""
        card = data.draw(st.sampled_from(self._loaded_cards()), label="card")
        result = self._run_import(card, _Runner(cancel_after=cancel_after))
        event(f"interrupted import: cancelled={bool(result.get('cancelled'))}")

    @precondition(lambda self: self._loaded_cards())
    @rule(data=st.data(), room=st.integers(1, 3), run_parts=st.integers(1, 6))
    def import_card_in_parts(self, data, room, run_parts):
        """An import too big for this computer: each part is copied to local
        staging and archived before the next. ``run_parts`` stops some early."""
        from pathlib import Path

        import move
        from import_job import ImportParams, run_import_job
        from import_job.part_plan import ImportPart, build_units, next_part

        card = data.draw(st.sampled_from(self._loaded_cards()), label="card")
        paths = [Path(self.cards[card], name) for name in self._card_images(card)]
        card_hashes = {_sha256(path) for path in paths}
        times = {path: datetime.fromtimestamp(path.stat().st_mtime) for path in paths}
        units = build_units(dict.fromkeys(paths, 1), times, "%Y/%Y-%m-%d")
        for number in range(1, run_parts + 1):
            count = next_part(units, max([room, *(unit.size for unit in units[:1])]))
            chosen = {path for unit in units[:count] for path in unit.paths}
            staged = os.path.join(self.root, "staging", f"import-{self.next_job}", os.path.basename(self.library))
            result = run_import_job(self._job(), _Runner(), self.db_path, self.ws_id, ImportParams(
                sources=[self.cards[card]], destination=staged, include_paths=chosen,
                previewed_count=len(paths), checked_count=len(chosen), part=ImportPart(number, len(paths))))
            self.db.conn.commit()
            if os.path.isdir(staged) and any(row["folder_path"].startswith(staged) for row in self._catalog_rows()):
                folder = workspace_folders.add_folder(self.db, staged, link_to_workspace=False)
                before_disk, before_rows = self._disk_snapshot(), self._catalog_rows()
                moved = move.move_folder(self.db, folder, self.root, merge=True, allow_tracked_merge=True)
                self._record_verified_consolidations(staged, self.library, before_disk, before_rows, moved)
                if moved.get("errors"):
                    event(f"part archive error: {_error_kind(moved['errors'][0])}")
                    return
            if not result.get("ok"):
                return
            del units[:count]
            if not units:
                event(f"import in {number} parts finished")
                self._check_finished_import(result, card, card_hashes)
                return
        event("import in parts stopped early")

    def _merged_into_raw(self, old_id, new_id, path):
        """A JPEG photo pairing folded into its RAW: its row is gone by design."""
        self.allowed_catalog_deletions.add(old_id)

    @rule(incremental=st.booleans())
    def scan_own_folder(self, incremental):
        import scanner

        own_root = os.path.dirname(self.own_folder)
        scanner.scan(
            own_root, self.db,
            options=ScanOptions(incremental=incremental, thumb_cache_dir=self.thumbs),
            hooks=ScanHooks(photo_merged=self._merged_into_raw),
        )
        self._check_scan_catalogs_folder(own_root)
        rows_before = self._catalog_rows()
        counts = scanner.scan(
            own_root, self.db,
            options=ScanOptions(incremental=incremental, thumb_cache_dir=self.thumbs),
        )
        assert not counts["merged_companions"], (
            f"rescanning an unchanged folder merged {counts['merged_companions']} "
            "companion JPEG(s) into their RAW again"
        )
        assert sorted(map(sorted, map(dict.items, self._catalog_rows()))) == sorted(
            map(sorted, map(dict.items, rows_before))
        ), "rescanning an unchanged folder changed the catalog rows"

    @rule(interrupted=st.booleans(), rollback=st.booleans())
    def migrate_offline_managed_photo_storage(self, interrupted, rollback):
        """Relocation and its recovery keep managed photos and catalog paths usable."""
        from pathlib import Path

        import scanner
        from services import storage_migration

        self.next_seed += 1
        home = Path(self.root) / f"storage-migration-{self.next_seed}"
        source, native, cache = home / "legacy", home / "data", home / "cache"
        source.mkdir(parents=True)
        probe = source / "probe"
        try:
            probe.symlink_to(source, target_is_directory=True)
            probe.unlink()
        except OSError:
            event("storage migration: symlinks unavailable")
            return
        photo = source / "working" / f"MANAGED_{self.next_seed}.jpg"
        _write_photo(str(photo), self.next_seed, self._new_capture_time(0))
        scanner.scan(str(photo.parent), self.db,
                     options=ScanOptions(thumb_cache_dir=self.thumbs))
        self.snapshot = self._disk_snapshot()
        before_hash = _sha256(str(photo))
        journal = home / "journal.json"
        real_link = storage_migration._link

        def fail_after_move(path, target, directory):
            if path.parent == source:
                raise OSError("simulated migration crash")
            real_link(path, target, directory)

        with pytest.MonkeyPatch.context() as patch:
            patch.setattr(storage_migration, "_paths", lambda: (source, native, cache, journal))
            if interrupted:
                with pytest.MonkeyPatch.context() as crash:
                    crash.setattr(storage_migration, "_link", fail_after_move)
                    with pytest.raises(OSError, match="simulated migration crash"):
                        storage_migration.migrate()
                storage_migration.migrate(rollback=rollback)
            else:
                storage_migration.migrate()
        assert _sha256(str(photo)) == before_hash
        assert not journal.exists()
        event(f"storage migration: interrupted={interrupted}, rollback={interrupted and rollback}")

    @rule(incremental=st.booleans())
    def scan_own_folder_into_a_collection(self, incremental):
        """Scan the folder and collect what it reported the way Process and
        import-in-place do: ids from ``photo_callback``, each id a pairing
        merge retires replaced by its RAW's, saved as a static collection."""
        import scanner

        reported = []

        def on_photo(photo_id, _path):
            if photo_id not in reported:
                reported.append(photo_id)

        def on_merged(old_id, new_id, path):
            self._merged_into_raw(old_id, new_id, path)
            if old_id in reported:
                reported.remove(old_id)
                on_photo(new_id, path)

        own_root = os.path.dirname(self.own_folder)
        scanner.scan(
            own_root, self.db,
            options=ScanOptions(incremental=incremental, thumb_cache_dir=self.thumbs),
            hooks=ScanHooks(photo=on_photo, photo_merged=on_merged),
        )
        self._check_scan_catalogs_folder(own_root)
        if reported:
            self.db.collections.add(
                f"Scan {self.next_job}",
                json.dumps([{"field": "photo_ids", "value": reported}]),
            )
            self.db.commit()
            self.next_job += 1
        live = {row["id"] for row in self._catalog_rows()}
        assert set(reported) <= live, (
            f"the scan reported photo ids {sorted(set(reported) - live)} "
            "that no longer exist once it finished"
        )

    @precondition(lambda self: self._catalog_rows())
    @rule(data=st.data())
    def hand_pick_photos_into_a_collection(self, data):
        """Add a few cataloged photos to a static collection, as Browse's
        "Add to collection" does, so every later delete, archive merge and
        pairing merge can land on a collection member."""
        ids = [row["id"] for row in self._catalog_rows()]
        chosen = data.draw(st.lists(st.sampled_from(ids), min_size=1, max_size=4, unique=True))
        self.db.collections.add(
            f"Picked {self.next_job}",
            json.dumps([{"field": "photo_ids", "value": chosen}]),
        )
        self.db.commit()
        self.next_job += 1

    def _check_scan_catalogs_folder(self, root):
        cataloged = set()
        companions = {}
        for row in self.db.conn.execute(
            "SELECT f.path, p.filename, p.companion_path, c.file_hash"
            " FROM photos p JOIN folders f ON f.id = p.folder_id"
            " LEFT JOIN companion_identities c"
            " ON c.photo_id = p.id AND c.filename = p.companion_path"
        ):
            cataloged.add(os.path.normcase(os.path.join(row[0], row[1])))
            if row[2]:
                companions[os.path.normcase(os.path.join(row[0], row[2]))] = row[3]
        for dirpath, _dirnames, filenames in os.walk(root):
            for name in filenames:
                if not name.lower().endswith(ORIGINAL_EXTENSIONS):
                    continue
                path = os.path.join(dirpath, name)
                key = os.path.normcase(path)
                if key in cataloged:
                    continue
                assert key in companions, f"scan left {path} out of the catalog"
                assert companions[key] == _sha256(path), (
                    f"{path} is its RAW's companion, but the stored identity "
                    "does not match its bytes"
                )

    @precondition(lambda self: self._has_visible_photos())
    @rule(data=st.data())
    def move_some_photos(self, data):
        import move

        visible = self._visible_photo_ids()
        if not visible:
            return
        rows = self._catalog_rows()
        chosen = data.draw(st.lists(st.sampled_from(visible),
                                    min_size=1, max_size=3, unique=True))
        dest = data.draw(st.sampled_from([
            os.path.join(self.moved, "picked"),
            os.path.join(self.library, "picked"),
            self.own_folder,
        ]))
        os.makedirs(dest, exist_ok=True)
        result = move.move_photos(self.db, chosen, dest)
        event(f"move_photos: moved={bool(result.get('moved'))} errors={bool(result.get('errors'))}")
        for error in result.get("errors") or []:
            event(f"move_photos error: {_error_kind(error)}")

    def _visible_paired_photo_ids(self):
        visible = set(self._visible_photo_ids())
        return [
            r[0] for r in self.db.conn.execute(
                "SELECT id FROM photos WHERE companion_path IS NOT NULL ORDER BY id"
            ) if r[0] in visible
        ]

    @precondition(lambda self: self._visible_paired_photo_ids())
    @rule(data=st.data(), cleanup_fails=st.booleans())
    def move_photos_when_a_companion_copy_fails(self, data, cleanup_fails):
        """Move Photos where a RAW's companion JPEG fails to copy (the share
        drops mid-photo), and removing the photo's partial copy from the
        destination can fail too (Windows antivirus holding the new file).

        The photo stays at its source with its catalog row, the rest of the
        batch still moves, and every failure is reported.
        """
        import move

        paired = data.draw(st.sampled_from(self._visible_paired_photo_ids()))
        others = data.draw(st.lists(st.sampled_from(self._visible_photo_ids()),
                                    max_size=2, unique=True))
        chosen = [paired] + [pid for pid in others if pid != paired]
        dest = data.draw(st.sampled_from([
            os.path.join(self.moved, "picked"),
            os.path.join(self.library, "picked"),
        ]))
        os.makedirs(dest, exist_ok=True)
        before_folder, before_path = self.db.conn.execute(
            "SELECT f.id, f.path FROM photos p JOIN folders f ON f.id = p.folder_id "
            "WHERE p.id = ?", (paired,),
        ).fetchone()
        already_there = os.path.normcase(before_path) == os.path.normcase(dest)
        companions = {
            os.path.normcase(p) for p in self._paired_companion_paths()
        }
        failing_names = {
            r[0] for r in self.db.conn.execute(
                "SELECT filename FROM photos WHERE companion_path IS NOT NULL"
            )
        }
        real_copy = move.photos._copy_and_verify
        real_remove = os.remove

        def copy_and_verify(src, dst):
            if os.path.normcase(src) in companions:
                raise OSError("simulated: share dropped mid-copy")
            return real_copy(src, dst)

        def remove(path, *args, **kwargs):
            if cleanup_fails and \
                    os.path.normcase(os.path.dirname(path)) == os.path.normcase(dest) and \
                    os.path.basename(path) in failing_names:
                raise PermissionError("simulated: destination copy is locked")
            return real_remove(path, *args, **kwargs)

        move.photos._copy_and_verify = copy_and_verify
        os.remove = remove
        try:
            result = move.move_photos(self.db, chosen, dest)
        finally:
            move.photos._copy_and_verify = real_copy
            os.remove = real_remove
        errors = result.get("errors") or []
        # A companion that cannot be copied means the photo never moves, and
        # the reason reaches the user (unless it already sat in ``dest``).
        row = self.db.conn.execute(
            "SELECT p.filename, p.companion_path, p.folder_id FROM photos p "
            "WHERE p.id = ?", (paired,),
        ).fetchone()
        assert row["folder_id"] == before_folder, (
            f"photo {paired} moved although its companion never copied"
        )
        if not already_there:
            assert any(row["filename"] in e or row["companion_path"] in e
                       for e in errors), errors
        if cleanup_fails and any("partial copy could not be removed" in e for e in errors):
            event("move_photos: partial copy left at destination")
        event(f"move_photos with failing companion: moved={result.get('moved')}")

    @precondition(lambda self: self._has_visible_photos())
    @rule(data=st.data(), locked=st.sampled_from(["original", "companion"]))
    def move_photos_when_a_source_file_cannot_be_deleted(self, data, locked):
        """Move Photos where deleting a moved photo's original, or only its
        companion JPEG, from the source fails (a file another app holds open
        on Windows, a read-only source). The copy at the destination is
        already cataloged, and the error says which file was left behind.
        """
        import move

        visible = self._visible_photo_ids()
        chosen = data.draw(st.lists(st.sampled_from(visible),
                                    min_size=1, max_size=3, unique=True))
        dest = data.draw(st.sampled_from([
            os.path.join(self.moved, "picked"),
            os.path.join(self.library, "picked"),
        ]))
        os.makedirs(dest, exist_ok=True)
        before = {
            r["id"]: r for r in (dict(row) for row in self.db.conn.execute(
                "SELECT p.id, p.filename, p.companion_path, f.path AS folder_path "
                "FROM photos p JOIN folders f ON f.id = p.folder_id"))
            if r["id"] in chosen
        }
        locked_paths = {
            os.path.normcase(os.path.join(
                r["folder_path"],
                r["filename"] if locked == "original" else (r["companion_path"] or ""),
            ))
            for r in before.values()
            if locked == "original" or r["companion_path"]
        }
        real_remove = os.remove

        def remove(path, *args, **kwargs):
            if os.path.normcase(path) in locked_paths:
                raise PermissionError("simulated: file is open in another app")
            return real_remove(path, *args, **kwargs)

        os.remove = remove
        try:
            result = move.move_photos(self.db, chosen, dest)
        finally:
            os.remove = real_remove
        errors = result.get("errors") or []
        after = {r["id"]: r for r in self._catalog_rows() if r["id"] in before}
        for pid, row in before.items():
            moved = pid in after and \
                os.path.normcase(after[pid]["folder_path"]) == os.path.normcase(dest) and \
                os.path.normcase(row["folder_path"]) != os.path.normcase(dest)
            if not moved:
                continue
            mine = [e for e in errors if e.startswith(f"{row['filename']}: moved")]
            original_left = os.path.exists(os.path.join(row["folder_path"], row["filename"]))
            if original_left:
                assert any("the original could not be deleted" in e for e in mine), errors
            elif mine:
                # Only a companion was left; the message must not claim the
                # original was kept.
                assert all("original deleted" in e for e in mine), mine
            event(f"move_photos with {locked} locked: original_left={original_left} reported={bool(mine)}")

    @precondition(lambda self: self._has_visible_photos())
    @rule(data=st.data())
    def move_a_folder(self, data):
        import move

        folders = self._photo_folders()
        if not folders:
            return
        folder = data.draw(st.sampled_from(folders))
        dest = data.draw(st.sampled_from([self.moved, os.path.join(self.moved, "nested")]))
        os.makedirs(dest, exist_ok=True)
        # The call shapes the app uses: the Move Folder route (``merge`` from
        # the request), and the Work Locally / NAS archive flows, which merge
        # into folders Vireo already tracks and verify contents first.
        shape = data.draw(st.sampled_from(["route", "route_merge", "archive"]))
        kwargs = {
            "route": {},
            "route_merge": {"merge": True},
            "archive": {"merge": True, "allow_tracked_merge": True},
        }[shape]
        before_disk = self._disk_snapshot()
        before_rows = self._catalog_rows()
        result = move.move_folder(self.db, folder["id"], dest, **kwargs)
        if kwargs.get("merge"):
            target = (result or {}).get("merged_into_existing") or os.path.join(dest, os.path.basename(folder["path"]))
            self._record_verified_consolidations(folder["path"], target, before_disk, before_rows, result)
        event(f"move_folder: {sorted(k for k, v in (result or {}).items() if v)[:4]}")
        for error in (result or {}).get("errors") or []:
            event(f"move_folder error: {_error_kind(error)}")

    @precondition(lambda self: self._has_visible_photos())
    @rule(data=st.data(), merge=st.booleans(),
          launch_error=st.sampled_from(["permission", "e2big"]))
    def move_a_folder_when_rsync_cannot_start(self, data, merge, launch_error):
        """Move Folder where rsync exists but cannot be started (not
        executable, or an argv over the platform limit). The move fails as a
        reported error; the folder, its photos and its catalog rows stay."""
        import move

        folders = self._photo_folders()
        if not folders:
            return
        folder = data.draw(st.sampled_from(folders))
        dest = data.draw(st.sampled_from([self.moved, os.path.join(self.moved, "nested")]))
        os.makedirs(dest, exist_ok=True)
        error = {
            "permission": PermissionError(13, "Permission denied"),
            "e2big": OSError(7, "Argument list too long"),
        }[launch_error]
        real_rsync = move.folder_transfer._run_rsync_streamed

        def cannot_start(*_args, **_kwargs):
            raise error

        before_rows = sorted((r["id"], r["folder_path"]) for r in self._catalog_rows())
        move.folder_transfer._run_rsync_streamed = cannot_start
        try:
            result = move.move_folder(self.db, folder["id"], dest, merge=merge)
        finally:
            move.folder_transfer._run_rsync_streamed = real_rsync
        assert result["moved"] == 0, result
        assert result["errors"], result
        # Refused before the copy (overlap, existing destination) or after it
        # failed to start: either way nothing in the catalog moved.
        assert sorted((r["id"], r["folder_path"]) for r in self._catalog_rows()) == before_rows
        for err in result["errors"]:
            event(f"move_folder with rsync that cannot start: {_error_kind(err)}")

    @precondition(lambda self: self._has_visible_photos())
    @rule(data=st.data())
    def move_photos_when_a_copy_lands_with_the_wrong_bytes(self, data):
        """Move Photos where every copy has the right size and the wrong
        bytes (a write the share dropped). No photo moves, each bad copy is
        removed from the destination, and the failures are reported."""
        import move

        chosen = data.draw(st.lists(st.sampled_from(self._visible_photo_ids()),
                                    min_size=1, max_size=3, unique=True))
        dest = data.draw(st.sampled_from([
            os.path.join(self.moved, "picked"),
            os.path.join(self.library, "picked"),
        ]))
        os.makedirs(dest, exist_ok=True)
        before_rows = sorted((r["id"], r["folder_path"]) for r in self._catalog_rows())
        real_copy = move.transfer.copy_via_temp
        damaged = []

        def copy_with_wrong_bytes(src, dst):
            real_copy(src, dst)
            _flip_last_byte(dst)
            damaged.append(dst)

        move.transfer.copy_via_temp = copy_with_wrong_bytes
        try:
            result = move.move_photos(self.db, chosen, dest)
        finally:
            move.transfer.copy_via_temp = real_copy
        assert result["moved"] == 0, result
        assert sorted((r["id"], r["folder_path"]) for r in self._catalog_rows()) == before_rows
        left = [path for path in damaged if os.path.lexists(path)]
        assert not left, f"copies with the wrong bytes left at the destination: {left}"
        if damaged:
            assert result["errors"], result
        event(f"move_photos with wrong-byte copies: damaged={len(damaged)}")

    @precondition(lambda self: self._has_visible_photos())
    @rule(data=st.data(), merge=st.booleans())
    def move_a_folder_when_a_copy_lands_with_the_wrong_bytes(self, data, merge):
        """Move Folder where the copy reports success but one file at the
        destination has the right size and the wrong bytes. The move fails
        as a reported error; the folder, its photos and its catalog rows
        stay where they were."""
        import shutil

        import move

        folders = self._photo_folders()
        if not folders:
            return
        folder = data.draw(st.sampled_from(folders))
        dest = data.draw(st.sampled_from([self.moved, os.path.join(self.moved, "nested")]))
        os.makedirs(dest, exist_ok=True)
        real_rsync = move.folder_transfer._run_rsync_streamed
        damaged = []

        def copy_with_wrong_bytes(src_path, dest_spec, *_args, **_kwargs):
            for root, _dirs, files in os.walk(src_path):
                rel = os.path.relpath(root, src_path)
                target = dest_spec if rel == "." else os.path.join(dest_spec, rel)
                os.makedirs(target, exist_ok=True)
                for name in files:
                    landed = os.path.join(target, name)
                    if os.path.lexists(landed):
                        continue
                    shutil.copy2(os.path.join(root, name), landed)
                    if not damaged and name.lower().endswith(ORIGINAL_EXTENSIONS):
                        _flip_last_byte(landed)
                        damaged.append(landed)
            return 0, "", False

        before_rows = sorted((r["id"], r["folder_path"]) for r in self._catalog_rows())
        move.folder_transfer._run_rsync_streamed = copy_with_wrong_bytes
        try:
            result = move.move_folder(self.db, folder["id"], dest, merge=merge)
        finally:
            move.folder_transfer._run_rsync_streamed = real_rsync
        if not damaged:
            # Refused before the copy, or a merge with nothing left to copy.
            event("move_folder with a wrong-byte copy: nothing was copied")
            return
        assert result["moved"] == 0, result
        assert result["errors"], result
        assert sorted((r["id"], r["folder_path"]) for r in self._catalog_rows()) == before_rows
        # A destination the move created is removed with the bad copy in it.
        # One that was already there is never removed, so the bad copy stays
        # for the user to deal with; take it away here so that later steps
        # start from a destination without a known-bad file.
        for path in damaged:
            if os.path.lexists(path):
                os.remove(path)
        for err in result["errors"]:
            event(f"move_folder with a wrong-byte copy: {_error_kind(err)}")

    @precondition(lambda self: self._has_visible_photos())
    @rule(data=st.data())
    def move_a_folder_by_date(self, data):
        """Move Folder with a date template: photos re-sorted by capture date."""
        import move

        folders = self._photo_folders()
        if not folders:
            return
        folder = data.draw(st.sampled_from(folders))
        dest = os.path.join(self.moved, "by-date")
        os.makedirs(dest, exist_ok=True)
        before_rows = self._catalog_rows()
        chosen = [r["id"] for r in before_rows if r["folder_path"] == folder["path"]]
        result = move.move_folder_by_date(self.db, folder["id"], dest, "%Y/%m")
        event(f"move_folder_by_date: {sorted(k for k, v in (result or {}).items() if v)[:4]}")
        for error in (result or {}).get("errors") or []:
            event(f"move_folder_by_date error: {_error_kind(error)}")

    @precondition(lambda self: self._has_visible_photos())
    @rule(data=st.data(), mode=st.sampled_from(["vireo", "disk", "disk_permanent"]))
    def delete_photos(self, data, mode):
        visible = self._visible_photo_ids()
        if not visible:
            return
        rows = self._catalog_rows()
        chosen = data.draw(st.lists(st.sampled_from(visible),
                                    min_size=1, max_size=3, unique=True))
        permanent_hashes = {}
        if mode == "disk_permanent":
            for row in rows:
                if row["id"] in chosen:
                    path = os.path.join(row["folder_path"], row["filename"])
                    if os.path.isfile(path):
                        permanent_hashes[row["id"]] = (path, _sha256(path))
        result = self._deleter().run_batch_delete(
            self.db, chosen, mode=mode,
            confirm_permanent=mode == "disk_permanent",
        )
        self._record_successful_deletions(chosen, result, permanent_hashes)
        event(f"delete {mode}: ok={result.get('ok')}")

    @precondition(lambda self: bool(self._visible_photo_ids()))
    @rule(data=st.data())
    def prepare_and_release_local_original(self, data):
        """A completed cache/release cycle preserves originals and visibility."""
        from offline_cache import cache_photo_original, release_photo_original

        pid = data.draw(st.sampled_from(self._visible_photo_ids()))
        photo = self.db.photos.get(pid)
        folder = self.db.folders.get(photo["folder_id"])
        # Keep generated cache files under the thumbnail root, which the
        # disk-copy invariant excludes; source files remain in its snapshot.
        cache_root = os.path.join(self.thumbs, "managed")
        cached = cache_photo_original(self.db, photo, cache_root, {folder["id"]: folder["path"]})
        if cached["status"] in {"cached", "skipped"}:
            outcome = release_photo_original(self.db, pid, cache_root)
            assert outcome["status"] == "released", outcome
            assert self.db.caches.offline_original_get(pid) is None
        event(f"prepare and release: {cached['status']}")

    @precondition(lambda self: bool(self._visible_photo_ids()))
    @rule(data=st.data())
    def decode_from_temporary_raw_copy(self, data):
        """Releasing temporary decode inputs must preserve the original bytes."""
        import raw_cache

        pid = data.draw(st.sampled_from(self._visible_photo_ids()))
        photo = self.db.photos.get(pid)
        folder = self.db.folders.get(photo["folder_id"])
        source = Path(folder["path"]) / photo["filename"]
        if source.suffix.lower() != RAW_EXTENSION or not source.is_file():
            return
        root = Path(self.thumbs)
        root.mkdir(exist_ok=True, parents=True)
        with pytest.MonkeyPatch.context() as patch:
            patch.setattr(raw_cache, "_other_volume", lambda *_: True)
            with raw_cache.cache_raw_reads(root), raw_cache.decode_input(source) as local:
                assert local.read_bytes() == source.read_bytes()
        raw_cache.release_idle(root)
        assert source.is_file()

    def _record_successful_deletions(self, chosen, result, permanent_hashes):
        if not result.get("ok"):
            return
        remaining = {row["id"] for row in self._catalog_rows()}
        succeeded = set(chosen) - set(result.get("failed_photo_ids") or []) - remaining
        self.allowed_catalog_deletions.update(succeeded)
        self.allowed_to_vanish.update(
            permanent_hashes[pid][1]
            for pid in succeeded
            if pid in permanent_hashes and not os.path.lexists(permanent_hashes[pid][0])
        )

    def _record_verified_consolidations(self, source_root, target_root, before_disk, before_rows, result):
        if not result or result.get("errors") or source_root == target_root:
            return
        after_disk = self._disk_snapshot()
        verified = {}
        for source, digest in before_disk.items():
            if os.path.commonpath([source_root, source]) != source_root:
                continue
            target = os.path.join(target_root, os.path.relpath(source, source_root))
            # Only this exact source copy may be consolidated, into the exact
            # receiver that already had identical bytes and still has them.
            if source not in after_disk and before_disk.get(target) == digest and after_disk.get(target) == digest:
                verified[source] = target
                self.allowed_to_vanish[digest] += 1
        # A tracked archive merge can also intentionally fold staged rows
        # into surviving rows. Transfer their visibility obligations instead
        # of silently forgetting the staged photo's prior workspace access.
        after_rows = {
            os.path.join(r["folder_path"], r["filename"]): r for r in self._catalog_rows()
        }
        dropped = set(result.get("dropped_photo_ids") or [])
        remaining_ids = {row["id"] for row in after_rows.values()}
        for row in before_rows:
            source = os.path.join(row["folder_path"], row["filename"])
            if row["id"] not in dropped or row["id"] in remaining_ids or source not in verified:
                continue
            receiver = after_rows.get(verified[source])
            if receiver is None or receiver["file_hash"] != before_disk[source]:
                continue
            self.allowed_catalog_deletions.add(row["id"])
            self.visibility.setdefault(receiver["id"], set()).update(self.visibility.get(row["id"], set()))

    # -- invariants ----------------------------------------------------------

    @invariant()
    def no_photo_lost_or_overwritten(self):
        now = self._disk_snapshot()
        overwritten = [
            p for p, digest in self.snapshot.items()
            if p in now and now[p] != digest
        ]
        assert not overwritten, f"files overwritten in place: {overwritten}"
        lost = Counter(self.snapshot.values()) - Counter(now.values()) - self.allowed_to_vanish
        assert not lost, (
            f"{sum(lost.values())} photo copy/copies vanished from disk without a permanent delete or verified consolidation: "
            + ", ".join(p for p, d in self.snapshot.items() if d in lost)
        )
        self.snapshot = now
        self.allowed_to_vanish = Counter()

    @invariant()
    def no_photo_drops_out_of_a_workspace(self):
        now = self._workspace_visibility()
        new_invisible = {
            pid: sorted(workspaces)
            for pid, workspaces in now.items()
            if pid not in self.visibility and self.ws_id not in workspaces
        }
        assert not new_invisible, (
            f"newly cataloged photos invisible to active workspace {self.ws_id}: {new_invisible}"
        )
        disappeared = set(self.visibility) - set(now) - self.allowed_catalog_deletions
        assert not disappeared, f"catalog photos disappeared without a successful delete: {sorted(disappeared)}"
        dropped = {
            pid: sorted(before - now[pid])
            for pid, before in self.visibility.items()
            if pid in now and before - now[pid]
        }
        assert not dropped, f"photos lost workspace visibility: {dropped}"
        self.visibility = now
        self.allowed_catalog_deletions = set()

    @invariant()
    def no_collection_names_a_missing_photo(self):
        live = {row[0] for row in self.db.conn.execute("SELECT id FROM photos")}
        dangling = {}
        for collection_id, rules in self.db.conn.execute(
            "SELECT id, rules FROM collections"
        ):
            for clause in json.loads(rules):
                if clause.get("field") != "photo_ids":
                    continue
                missing = sorted(set(clause["value"]) - live)
                if missing:
                    dangling[collection_id] = missing
        assert not dangling, (
            f"collections name photos that do not exist: {dangling}"
        )

    @invariant()
    def catalog_matches_disk(self):
        seen = {}
        for row in self._catalog_rows():
            path = os.path.join(row["folder_path"], row["filename"])
            assert os.path.isfile(path), (
                f"photo {row['id']} points at {path}, which does not exist"
            )
            assert row["file_hash"], f"photo {row['id']} has no recorded file hash"
            assert _sha256(path) == row["file_hash"], (
                f"photo {row['id']} records a hash that does not match {path}"
            )
            key = os.path.normcase(os.path.normpath(path))
            assert key not in seen, (
                f"photos {seen[key]} and {row['id']} both claim {path}"
            )
            seen[key] = row["id"]


PhotoSafetyMachine.TestCase.settings = settings.get_profile(PROFILE)
TestPhotoSafetyInvariants = PhotoSafetyMachine.TestCase


def test_move_photos_keeps_photo_visible_in_library(tmp_path):
    import move
    from db import Database

    shared = tmp_path / "shared"
    picked = tmp_path / "picked"
    picked.mkdir()
    _write_photo(str(shared / "DSC_0001.jpg"), 1, datetime(2026, 5, 1, 9, 0, 1))
    db = Database(str(tmp_path / "catalog.db"))
    try:
        key = db.catalog_key
        folder_id = workspace_folders.add_folder(db, str(shared), name="shared")
        photo_id = photo_ingest.add_photo(
            db, folder_id=folder_id, filename="DSC_0001.jpg", extension=".jpg",
            file_size=os.path.getsize(shared / "DSC_0001.jpg"), file_mtime=1.0,
        )

        result = move.move_photos(db, [photo_id], str(picked))

        assert result["moved"] == 1
        visible_to = {
            row[0] for row in db.conn.execute(
                "SELECT wf.workspace_id FROM photos p JOIN photo_workspace_visibility wf "
                "ON wf.photo_id = p.id WHERE p.id = ?",
                (photo_id,),
            )
        }
    finally:
        db.close()
    assert visible_to == {key}


@pytest.mark.parametrize(
    "remaining_paths,allowed_deletions,should_fail",
    [
        (["copy-a.jpg"], 0, True),
        ([], 1, True),
        (["copy-a.jpg"], 1, False),
        (["moved-a.jpg", "moved-b.jpg"], 0, False),
        (["copy-a.jpg", "copy-b.jpg", "new-copy.jpg"], 0, False),
    ],
    ids=["lost-duplicate", "delete-does-not-exempt-other-copy", "intentional-delete",
         "moved-copies", "additional-copy"],
)
def test_loss_invariant_counts_identical_copies(remaining_paths, allowed_deletions, should_fail):
    # Exercise the invariant itself without starting a random filesystem
    # sequence. Both original files deliberately contain identical bytes.
    machine = PhotoSafetyMachine.__new__(PhotoSafetyMachine)
    machine.snapshot = {"copy-a.jpg": "same-bytes", "copy-b.jpg": "same-bytes"}
    machine.allowed_to_vanish = Counter({"same-bytes": allowed_deletions})
    machine._disk_snapshot = lambda: dict.fromkeys(remaining_paths, "same-bytes")
    if should_fail:
        with pytest.raises(AssertionError, match="vanished from disk"):
            machine.no_photo_lost_or_overwritten()
    else:
        machine.no_photo_lost_or_overwritten()
        assert machine.snapshot == dict.fromkeys(remaining_paths, "same-bytes")
        assert not machine.allowed_to_vanish


@pytest.mark.parametrize("delete_catalog_row", [False, True], ids=["linkless-photo", "deleted-photo"])
def test_visibility_invariant_distinguishes_linkless_from_deleted(delete_catalog_row):
    import sqlite3
    from types import SimpleNamespace

    # Use real SQL to exercise the visibility query as well as the invariant.
    conn = sqlite3.connect(":memory:")
    try:
        conn.executescript(
            "CREATE TABLE photos (id INTEGER, folder_id INTEGER);"
            "CREATE TABLE workspace_folders (folder_id INTEGER, workspace_id INTEGER);"
            "INSERT INTO photos VALUES (1, 10);"
            "INSERT INTO workspace_folders VALUES (10, 1);"
        )
        _fixture_visibility_view(conn)
        machine = PhotoSafetyMachine.__new__(PhotoSafetyMachine)
        machine.db = SimpleNamespace(conn=conn)
        machine.allowed_catalog_deletions = set()
        machine.ws_id = 1
        machine.visibility = machine._workspace_visibility()
        assert machine.visibility == {1: {1}}
        conn.execute("DELETE FROM workspace_folders")
        if delete_catalog_row:
            conn.execute("DELETE FROM photos")
            machine.allowed_catalog_deletions = {1}
            machine.no_photo_drops_out_of_a_workspace()
            assert machine.visibility == {}
        else:
            with pytest.raises(AssertionError, match="photos lost workspace visibility"):
                machine.no_photo_drops_out_of_a_workspace()
    finally:
        conn.close()


@pytest.mark.parametrize("linked_workspace", [None, 2, 1], ids=["no-link", "wrong-workspace", "active-workspace"])
def test_new_catalog_photo_must_be_visible_to_active_workspace(linked_workspace):
    import sqlite3
    from types import SimpleNamespace

    conn = sqlite3.connect(":memory:")
    try:
        conn.executescript(
            "CREATE TABLE photos (id INTEGER, folder_id INTEGER);"
            "CREATE TABLE workspace_folders (folder_id INTEGER, workspace_id INTEGER);"
        )
        _fixture_visibility_view(conn)
        machine = PhotoSafetyMachine.__new__(PhotoSafetyMachine)
        machine.db = SimpleNamespace(conn=conn)
        machine.ws_id = 1
        machine.allowed_catalog_deletions = set()
        machine.visibility = machine._workspace_visibility()
        conn.execute("INSERT INTO photos VALUES (1, 10)")
        if linked_workspace is not None:
            conn.execute("INSERT INTO workspace_folders VALUES (10, ?)", (linked_workspace,))
        if linked_workspace == machine.ws_id:
            machine.no_photo_drops_out_of_a_workspace()
            assert machine.visibility == {1: {1}}
        else:
            with pytest.raises(AssertionError, match="newly cataloged photos invisible"):
                machine.no_photo_drops_out_of_a_workspace()
    finally:
        conn.close()


@pytest.mark.parametrize(
    "loss,should_fail",
    [("moved-sharing", True), ("moved-active", True), ("unrelated-sharing", True),
     ("undeclared-row-delete", True), ("declared-row-delete", False)],
)
def test_visibility_loss_requires_declared_deletion(loss, should_fail):
    import sqlite3
    from types import SimpleNamespace

    conn = sqlite3.connect(":memory:")
    try:
        conn.executescript(
            "CREATE TABLE photos (id INTEGER, folder_id INTEGER);"
            "CREATE TABLE workspace_folders (folder_id INTEGER, workspace_id INTEGER);"
            "INSERT INTO photos VALUES (1, 10), (2, 20);"
            "INSERT INTO workspace_folders VALUES (10, 1), (10, 2), (20, 1), (20, 2);"
        )
        _fixture_visibility_view(conn)
        machine = PhotoSafetyMachine.__new__(PhotoSafetyMachine)
        machine.db = SimpleNamespace(conn=conn)
        machine.ws_id = 1
        machine.visibility = machine._workspace_visibility()
        machine.allowed_catalog_deletions = set()
        if loss == "moved-sharing":
            conn.execute("DELETE FROM workspace_folders WHERE folder_id=10 AND workspace_id=2")
        elif loss == "moved-active":
            conn.execute("DELETE FROM workspace_folders WHERE folder_id=10 AND workspace_id=1")
        elif loss == "unrelated-sharing":
            conn.execute("DELETE FROM workspace_folders WHERE folder_id=20 AND workspace_id=2")
        else:
            conn.execute("DELETE FROM photos WHERE id=1")
            if loss == "declared-row-delete":
                machine.allowed_catalog_deletions = {1}
        if should_fail:
            with pytest.raises(AssertionError, match="photos (lost|disappeared)"):
                machine.no_photo_drops_out_of_a_workspace()
        else:
            machine.no_photo_drops_out_of_a_workspace()
            assert not machine.allowed_catalog_deletions
    finally:
        conn.close()


@pytest.mark.parametrize("stored_hash", [None, "", "wrong-hash", "correct"],
                         ids=["null-hash", "empty-hash", "wrong-hash", "matching-hash"])
def test_catalog_invariant_requires_matching_hash(tmp_path, stored_hash):
    path = tmp_path / "photo.jpg"
    path.write_bytes(b"readable-photo-bytes")
    machine = PhotoSafetyMachine.__new__(PhotoSafetyMachine)
    recorded = _sha256(path) if stored_hash == "correct" else stored_hash
    machine._catalog_rows = lambda: [
        {"id": 1, "folder_path": str(tmp_path), "filename": path.name, "file_hash": recorded}
    ]
    if stored_hash == "correct":
        machine.catalog_matches_disk()
    else:
        with pytest.raises(AssertionError, match="(no recorded file hash|hash that does not match)"):
            machine.catalog_matches_disk()


@pytest.mark.parametrize(
    "workspace,ok,skipped_duplicate,should_fail",
    [
        (2, True, 0, True),
        (1, True, 0, False),
        (2, False, 0, False),
        (2, True, 1, True),
        (2, True, 0, True),
    ],
    ids=[
        "other-workspace-only",
        "active-workspace",
        "reported-failure",
        "reimport-skipped-duplicate-in-other-workspace",
        "no-skip-still-fails",
    ],
)
def test_finished_import_checks_active_workspace_catalog(
    tmp_path, workspace, ok, skipped_duplicate, should_fail,
):
    import sqlite3
    from types import SimpleNamespace

    path = tmp_path / "photo.jpg"
    path.write_bytes(b"imported-photo")
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    try:
        conn.executescript(
            "CREATE TABLE photos (id INTEGER, folder_id INTEGER, filename TEXT, file_hash TEXT);"
            "CREATE TABLE folders (id INTEGER, path TEXT);"
            "CREATE TABLE workspace_folders (folder_id INTEGER, workspace_id INTEGER);"
            "INSERT INTO photos VALUES (1, 10, 'photo.jpg', NULL);"
        )
        _fixture_visibility_view(conn)
        conn.execute("INSERT INTO folders VALUES (10, ?)", (str(tmp_path),))
        conn.execute("INSERT INTO workspace_folders VALUES (10, ?)", (workspace,))
        machine = PhotoSafetyMachine.__new__(PhotoSafetyMachine)
        machine.db = SimpleNamespace(conn=conn)
        machine.ws_id = 1
        result = {
            "ok": ok, "copied": 0, "skipped_duplicate": skipped_duplicate,
            "failed": 0,
        }
        hashes = {_sha256(path)}
        if should_fail:
            with pytest.raises(AssertionError, match="not visible in the library"):
                machine._check_finished_import(result, "card", hashes)
        else:
            machine._check_finished_import(result, "card", hashes)
    finally:
        conn.close()


@pytest.mark.parametrize(
    "location,should_fail",
    [("card", True), ("nested", True), ("other-card", True),
     ("folder-symlink", True), ("file-symlink", True),
     ("prefix-sibling", False), ("library", False)],
)
@pytest.mark.parametrize("workspace", [1, 2], ids=["active", "duplicate-exception"])
def test_finished_import_requires_offcard_catalog_row(tmp_path, location, should_fail, workspace):
    """A row whose file lives on the card itself does not count: formatting
    the card would remove the only bytes, so the invariant must demand a copy
    outside every card root."""
    import sqlite3
    from types import SimpleNamespace

    card_root = tmp_path / "card"
    card_root.mkdir()
    library = tmp_path / "library"
    library.mkdir()
    other_card = tmp_path / "other-card"
    other_card.mkdir()
    source = card_root / "photo.jpg"
    source.write_bytes(b"imported-photo")
    if location == "folder-symlink":
        folder_path = tmp_path / "alias"
        try:
            folder_path.symlink_to(card_root, target_is_directory=True)
        except OSError as exc:
            pytest.skip(f"Directory symlinks unavailable: {exc}")
    else:
        folder_path = {
            "card": card_root, "nested": card_root / "nested",
            "other-card": other_card, "file-symlink": library,
            "prefix-sibling": tmp_path / "card-extra", "library": library,
        }[location]
        folder_path.mkdir(exist_ok=True)
    path = folder_path / "photo.jpg"
    if location == "file-symlink":
        try:
            path.symlink_to(source)
        except OSError as exc:
            pytest.skip(f"File symlinks unavailable: {exc}")
    elif not path.exists():
        path.write_bytes(b"imported-photo")
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    try:
        conn.executescript(
            "CREATE TABLE photos (id INTEGER, folder_id INTEGER, filename TEXT, file_hash TEXT);"
            "CREATE TABLE folders (id INTEGER, path TEXT);"
            "CREATE TABLE workspace_folders (folder_id INTEGER, workspace_id INTEGER);"
            "INSERT INTO photos VALUES (1, 10, 'photo.jpg', NULL);"
        )
        _fixture_visibility_view(conn)
        conn.execute("INSERT INTO folders VALUES (10, ?)", (str(folder_path),))
        conn.execute("INSERT INTO workspace_folders VALUES (10, ?)", (workspace,))
        machine = PhotoSafetyMachine.__new__(PhotoSafetyMachine)
        machine.db = SimpleNamespace(conn=conn)
        machine.ws_id = 1
        machine.cards = {"C1": str(card_root), "C2": str(other_card)}
        result = {"ok": True, "copied": 1, "skipped_duplicate": 1, "failed": 0}
        hashes = {_sha256(path)}
        if should_fail or workspace != 1:
            with pytest.raises(AssertionError, match="not visible in the library"):
                machine._check_finished_import(result, "C1", hashes)
        else:
            machine._check_finished_import(result, "C1", hashes)
    finally:
        conn.close()


@pytest.mark.parametrize("already_invisible", [False, True], ids=["newly-copied", "known-duplicate"])
def test_duplicate_skip_cannot_exempt_newly_invisible_copy(tmp_path, already_invisible):
    import sqlite3
    from types import SimpleNamespace

    visible = tmp_path / "visible"
    invisible = tmp_path / "invisible"
    visible.mkdir()
    invisible.mkdir()
    (visible / "duplicate.jpg").write_bytes(b"already-visible-duplicate")
    (invisible / "copied.jpg").write_bytes(b"different-photo")
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    try:
        conn.executescript(
            "CREATE TABLE photos (id INTEGER, folder_id INTEGER, filename TEXT, file_hash TEXT);"
            "CREATE TABLE folders (id INTEGER, path TEXT);"
            "CREATE TABLE workspace_folders (folder_id INTEGER, workspace_id INTEGER);"
            "INSERT INTO photos VALUES (1, 10, 'duplicate.jpg', NULL);"
            "INSERT INTO workspace_folders VALUES (10, 1);"
            "INSERT INTO workspace_folders VALUES (20, 2);"
        )
        _fixture_visibility_view(conn)
        conn.executemany("INSERT INTO folders VALUES (?, ?)", [(10, str(visible)), (20, str(invisible))])
        machine = PhotoSafetyMachine.__new__(PhotoSafetyMachine)
        machine.db = SimpleNamespace(conn=conn)
        machine.ws_id = 1
        machine.cards = {"card": str(tmp_path / "card")}
        if already_invisible:
            conn.execute("INSERT INTO photos VALUES (2, 20, 'copied.jpg', NULL)")
        if not already_invisible:
            # The duplicate was skipped; a different copied photo was linked
            # to the wrong workspace during the import.
            conn.execute("INSERT INTO photos VALUES (2, 20, 'copied.jpg', NULL)")
        hashes = {_sha256(visible / "duplicate.jpg"), _sha256(invisible / "copied.jpg")}
        result = {"ok": True, "copied": 1, "skipped_duplicate": 1, "failed": 0}
        with pytest.raises(AssertionError, match="not visible in the library"):
            machine._check_finished_import(result, "card", hashes)
    finally:
        conn.close()


@pytest.mark.parametrize(
    "ok,failed_ids,remaining_ids,selected_gone,allowed",
    [(True, [1], [1], False, False), (False, [], [], True, False),
     (True, [], [1], True, False), (True, [], [], False, False), (True, [], [], True, True)],
    ids=["failed-id", "failed-operation", "row-retained", "wrong-copy-deleted", "successful-delete"],
)
def test_only_successful_deletions_allow_identical_copy_loss(
    tmp_path, ok, failed_ids, remaining_ids, selected_gone, allowed,
):
    selected = tmp_path / "selected.jpg"
    selected.write_bytes(b"same-bytes")
    machine = PhotoSafetyMachine.__new__(PhotoSafetyMachine)
    machine.allowed_catalog_deletions = set()
    machine.allowed_to_vanish = Counter()
    machine._catalog_rows = lambda: [{"id": pid} for pid in remaining_ids]
    if selected_gone:
        selected.unlink()
    machine._record_successful_deletions(
        [1], {"ok": ok, "failed_photo_ids": failed_ids}, {1: (str(selected), "same-bytes")},
    )
    assert machine.allowed_catalog_deletions == ({1} if ok and not failed_ids and not remaining_ids else set())
    machine.snapshot = {"selected.jpg": "same-bytes", "card-copy.jpg": "same-bytes"}
    machine._disk_snapshot = lambda: {"surviving-copy.jpg": "same-bytes"}
    if allowed:
        machine.no_photo_lost_or_overwritten()
    else:
        with pytest.raises(AssertionError, match="vanished from disk"):
            machine.no_photo_lost_or_overwritten()


@pytest.mark.parametrize(
    "extra_loss,should_fail", [(None, False), ("unique", True), ("unrelated-copy", True), ("receiver", True)],
)
def test_verified_consolidation_preserves_unique_bytes_and_unrelated_copies(tmp_path, extra_loss, should_fail):
    source = str(tmp_path / "source")
    target = str(tmp_path / "target")
    staged = os.path.join(source, "duplicate.jpg")
    receiver = os.path.join(target, "duplicate.jpg")
    unique = os.path.join(source, "unique.jpg")
    unique_receiver = os.path.join(target, "unique.jpg")
    card = str(tmp_path / "card.jpg")
    before = {staged: "same", receiver: "same", card: "same", unique: "unique"}
    after = {receiver: "same", card: "same", unique_receiver: "unique"}
    if extra_loss == "unique":
        del after[unique_receiver]
    elif extra_loss == "unrelated-copy":
        del after[card]
    elif extra_loss == "receiver":
        del after[receiver]
    machine = PhotoSafetyMachine.__new__(PhotoSafetyMachine)
    machine.snapshot = before
    machine.allowed_to_vanish = Counter()
    machine.allowed_catalog_deletions = set()
    machine.visibility = {}
    machine._disk_snapshot = lambda: after
    machine._catalog_rows = lambda: []
    machine._record_verified_consolidations(source, target, before, [], {"moved": 1, "errors": []})
    if should_fail:
        with pytest.raises(AssertionError, match="vanished from disk"):
            machine.no_photo_lost_or_overwritten()
    else:
        machine.no_photo_lost_or_overwritten()
        assert set(before.values()) <= set(after.values())


def test_reimport_moved_duplicate_is_visible_after_folder_unlink():
    import move

    machine = PhotoSafetyMachine()
    try:
        machine.first_shoot(["DSC_0001.jpg"], 0)
        first = machine._run_import(CARDS[0], _Runner())
        assert first["ok"] and first["copied"] == 1
        folder = machine._photo_folders()[0]
        moved = move.move_folder(machine.db, folder["id"], machine.moved)
        assert moved["moved"] == 1 and not moved["errors"]
        unlink_library_folders(machine.db)
        result = machine._run_import(CARDS[0], _Runner())
        assert result["ok"] and not result["failed"]
        # Read production visibility directly, independently of the model.
        visible = [
            r[0] for r in machine.db.conn.execute(
                "SELECT p.id FROM photos p JOIN photo_workspace_visibility wf "
                "ON wf.photo_id = p.id WHERE wf.workspace_id = ? ORDER BY p.id",
                (machine.ws_id,),
            )
        ]
    finally:
        machine.teardown()
    assert visible, "successful duplicate reimport is invisible in the library"



def test_archive_merge_keeps_both_photos_in_library():
    import move

    machine = PhotoSafetyMachine()

    def check():
        machine.no_photo_lost_or_overwritten()
        machine.no_photo_drops_out_of_a_workspace()
        machine.catalog_matches_disk()

    def import_card():
        card_hashes = {
            _sha256(os.path.join(machine.cards[CARDS[0]], n))
            for n in machine._card_images(CARDS[0])
        }
        result = machine._run_import(CARDS[0], _Runner())
        machine._check_finished_import(result, CARDS[0], card_hashes)
        check()

    def move_a_folder(folder, dest, **kwargs):
        before_disk, before_rows = machine._disk_snapshot(), machine._catalog_rows()
        os.makedirs(dest, exist_ok=True)
        result = move.move_folder(machine.db, folder["id"], dest, **kwargs)
        assert not result["errors"]
        if kwargs.get("merge"):
            target = result.get("merged_into_existing") or os.path.join(
                dest, os.path.basename(folder["path"]))
            machine._record_verified_consolidations(
                folder["path"], target, before_disk, before_rows, result)
        check()
        return result

    try:
        machine.first_shoot(["DSC_0001.jpg", "DSC_0002.jpg"], 0)
        import_card()
        imported = machine._photo_folders()[0]
        move_a_folder(imported, machine.moved)
        result = machine._deleter().run_batch_delete(machine.db, [1], mode="vireo")
        machine._record_successful_deletions([1], result, {})
        check()
        # The card still holds the deleted photo, so it comes back in a new
        # library folder.
        import_card()
        check()
        reimported = next(f for f in machine._photo_folders() if f["id"] != imported["id"])
        nested = os.path.join(machine.moved, "nested")
        move_a_folder(reimported, nested)
        shared = next(f for f in machine._photo_folders() if f["id"] == imported["id"])
        merged = move_a_folder(
            shared, nested,
            merge=True, allow_tracked_merge=True,
        )
        assert merged["merge"]["merged_folders"] == 1
        assert len(machine._visible_photo_ids()) == 2
    finally:
        machine.teardown()


def test_crashed_import_archive_merge_consolidates_verified_copy():
    import gc

    import move

    machine = PhotoSafetyMachine()
    try:
        machine.first_shoot(["DSC_0001.jpg", "DSC_0002.jpg"], 0)
        assert machine._run_import(CARDS[0], _Runner())["ok"]
        machine.no_photo_lost_or_overwritten()
        machine.no_photo_drops_out_of_a_workspace()
        folder = machine._photo_folders()[0]
        assert not move.move_folder(machine.db, folder["id"], machine.moved)["errors"]
        machine.no_photo_lost_or_overwritten()
        machine.no_photo_drops_out_of_a_workspace()
        removed = machine._visible_photo_ids()[0]
        result = machine._deleter().run_batch_delete(machine.db, [removed], mode="vireo")
        machine._record_successful_deletions([removed], result, {})
        machine.no_photo_lost_or_overwritten()
        machine.no_photo_drops_out_of_a_workspace()
        with pytest.raises(_SimulatedCrash):
            machine._run_import(CARDS[0], _Runner(crash_after=4))
        gc.collect()
        machine.db.conn.rollback()
        machine.no_photo_lost_or_overwritten()
        machine.no_photo_drops_out_of_a_workspace()
        folder = next(f for f in machine._photo_folders() if f["path"].startswith(machine.library + os.sep))
        before_disk = machine._disk_snapshot()
        before_rows = machine._catalog_rows()
        result = move.move_folder(
            machine.db, folder["id"], machine.moved,
            merge=True, allow_tracked_merge=True,
        )
        assert not result["errors"]
        machine._record_verified_consolidations(
            folder["path"], result["merged_into_existing"], before_disk, before_rows, result,
        )
        assert sum(machine.allowed_to_vanish.values()) == 1
        machine.no_photo_lost_or_overwritten()
        machine.no_photo_drops_out_of_a_workspace()
        machine.catalog_matches_disk()
        assert set(before_disk.values()) <= set(machine.snapshot.values())
    finally:
        machine.teardown()


@pytest.mark.parametrize("preserve_source_access", [True, False])
def test_consolidated_catalog_identity_retains_old_workspace_access(tmp_path, preserve_source_access):
    source = str(tmp_path / "source")
    target = str(tmp_path / "target")
    original = os.path.join(source, "photo.jpg")
    receiver = os.path.join(target, "photo.jpg")
    before_rows = [{"id": 1, "folder_path": source, "filename": "photo.jpg", "file_hash": "same"}]
    after_rows = [{"id": 2, "folder_path": target, "filename": "photo.jpg", "file_hash": "same"}]
    before_disk = {original: "same", receiver: "same"}
    machine = PhotoSafetyMachine.__new__(PhotoSafetyMachine)
    machine.allowed_to_vanish = Counter()
    machine.allowed_catalog_deletions = set()
    machine.ws_id = 1
    machine.visibility = {1: {1}, 2: {2}}
    machine._disk_snapshot = lambda: {receiver: "same"}
    machine._catalog_rows = lambda: after_rows
    machine._workspace_visibility = lambda: {2: {1, 2} if preserve_source_access else {2}}
    machine._record_verified_consolidations(
        source, target, before_disk, before_rows, {"errors": [], "dropped_photo_ids": [1]},
    )
    if preserve_source_access:
        machine.no_photo_drops_out_of_a_workspace()
    else:
        with pytest.raises(AssertionError, match="photos lost workspace visibility"):
            machine.no_photo_drops_out_of_a_workspace()


@pytest.mark.parametrize("route", ["remove", "delete-sidecars"])
def test_missing_original_sidecar_cleanup_keeps_sidecars_living_files_own(app_and_db, tmp_path, route):
    """Missing Originals sidecar cleanup deletes only sidecars nothing else owns.

    RAW+JPEG twins share ``IMG_1.xmp``. When the RAW goes missing and its
    JPEG stays, that sidecar is still the JPEG's metadata and must survive;
    the RAW's own darktable sidecar ``IMG_1.CR3.xmp`` is the leftover.
    """
    app, db = app_and_db
    client = app.test_client()
    folder = tmp_path / "shoot"
    folder.mkdir()
    folder_id = workspace_folders.add_folder(db, str(folder), name="shoot")
    raw_id = photo_ingest.add_photo(
        db, folder_id=folder_id, filename="IMG_1.CR3", extension=".cr3",
        file_size=1, file_mtime=1.0,
    )
    jpeg_id = photo_ingest.add_photo(
        db, folder_id=folder_id, filename="IMG_1.JPG", extension=".jpg",
        file_size=1, file_mtime=1.0,
    )
    (folder / "IMG_1.JPG").write_bytes(b"jpeg")
    (folder / "IMG_1.xmp").write_text("<x:xmpmeta>jpeg rating</x:xmpmeta>")
    (folder / "IMG_1.CR3.xmp").write_text("<x:xmpmeta>raw edits</x:xmpmeta>")

    if route == "remove":
        resp = client.post("/api/photos/missing/remove", json={
            "photo_ids": [raw_id], "delete_sidecars": True, "mode": "vireo",
        })
        assert resp.status_code == 200, resp.get_data(as_text=True)
        assert resp.get_json()["sidecars_deleted"] == 1
    else:
        resp = client.post("/api/photos/missing/delete-sidecars", json={"photo_ids": [raw_id]})
        assert resp.status_code == 200, resp.get_data(as_text=True)
        assert resp.get_json() == {
            "deleted": 1, "skipped": 0, "sidecars_failed": [], "sidecars_failed_total": 0,
        }

    assert sorted(os.listdir(folder)) == ["IMG_1.JPG", "IMG_1.xmp"]
    assert (folder / "IMG_1.xmp").read_text() == "<x:xmpmeta>jpeg rating</x:xmpmeta>"
    assert db.photos.get(jpeg_id) is not None


def test_send_to_nas_keeps_imported_day_in_day_scoped_workspace():
    """Exercise the visibility invariant across the verified NAS copy and catalog fold."""
    from services import moves_merge

    machine = PhotoSafetyMachine()
    try:
        machine.first_shoot(["DSC_0001.jpg"], 0)
        assert machine._run_import(CARDS[0], _Runner())["ok"]
        day = machine._photo_folders()[0]
        db = machine.db
        base = workspace_folders.add_folder(db, machine.moved, link_to_workspace=False)
        previous = os.path.join(machine.moved, "earlier-day")
        os.makedirs(previous)
        workspace_folders.add_folder(db, previous, parent_id=base)
        # Restricted scans root the photo-bearing days, not the import container.
        stage = workspace_folders.add_folder(db, machine.library, link_to_workspace=False)
        workspace_folders.add_workspace_folder(db, machine.ws_id, day["id"])
        machine.no_photo_drops_out_of_a_workspace()
        machine.no_photo_lost_or_overwritten()
        shutil.copytree(machine.library, machine.moved, dirs_exist_ok=True)
        moves_merge.merge_staged_tree_into_archive(db, stage, machine.moved)
        machine.no_photo_drops_out_of_a_workspace()
        machine.no_photo_lost_or_overwritten()
        machine.catalog_matches_disk()
    finally:
        machine.teardown()
