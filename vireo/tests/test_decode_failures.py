"""A NAS that drops during a read must not leave a healthy photo marked unreadable."""

import io
import os
from types import SimpleNamespace

import decode_failures
import pytest
import rawpy
from PIL import Image
from render_source import has_current_working_copy_failure, record_working_copy_failure
from services import photo_ingest, workspace_folders


@pytest.fixture
def decoder(monkeypatch):
    """Decode any RAW whose bytes start with ``healthy`` to 6000 x 4000."""
    decoder = SimpleNamespace(size=(6000, 4000), preview=None, read=[])

    class Raw:
        scale = 1

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

        def extract_thumb(self):
            if decoder.preview is None:
                raise rawpy.LibRawNoThumbnailError(b"no thumbnail")
            data = io.BytesIO()
            Image.new("RGB", decoder.preview).save(data, "JPEG")
            return SimpleNamespace(format=rawpy.ThumbFormat.JPEG, data=data.getvalue())

        @property
        def sizes(self):
            width, height = decoder.size or (6000, 4000)
            return SimpleNamespace(width=width // self.scale, height=height // self.scale)

        def postprocess(self, *, half_size, **kwargs):
            if decoder.size is None:
                raise rawpy.LibRawFileUnsupportedError(b"Unsupported file format or not RAW file")
            self.scale = 2 if half_size else 1  # libraw reports the decoded size from here on

    def imread(source):
        data = source.read()
        decoder.read.append(data)
        if not data.startswith(b"healthy"):
            raise rawpy.LibRawIOError(b"Input/output error")
        return Raw()

    monkeypatch.setattr(rawpy, "imread", imread)
    return decoder


def _raw(tmp_path, content=b"healthy bytes"):
    path = tmp_path / "bird.nef"
    path.write_bytes(content)
    return str(path)


def _photo(db, path):
    folder = workspace_folders.add_folder(db, os.path.dirname(path), name="Trip")
    pid = photo_ingest.add_photo(
        db, folder, os.path.basename(path), ".nef", os.path.getsize(path), 42.0, width=6000, height=4000,
    )
    db.commit()
    return pid


def test_a_healthy_file_read_during_a_drop_is_not_marked(db, tmp_path, photo_share, decoder):
    path = _raw(tmp_path)
    pid = _photo(db, path)
    record_working_copy_failure(db, db.photos.get(pid), path)
    assert decoder.read == [b"healthy bytes"]
    assert not has_current_working_copy_failure(db.photos.get(pid))


def test_a_damaged_file_on_the_share_is_still_marked(db, tmp_path, photo_share, decoder):
    path = _raw(tmp_path, b"damaged")
    pid = _photo(db, path)
    record_working_copy_failure(db, db.photos.get(pid), path)
    assert has_current_working_copy_failure(db.photos.get(pid))


def test_nothing_is_read_or_marked_while_the_share_is_away(db, tmp_path, photo_share, decoder):
    path = _raw(tmp_path, b"damaged")
    pid = _photo(db, path)
    photo_share.online = False
    record_working_copy_failure(db, db.photos.get(pid), path)
    assert decoder.read == []
    assert not has_current_working_copy_failure(db.photos.get(pid))


@pytest.mark.parametrize("outcome", ["error", "short"])
def test_a_share_that_drops_again_leaves_the_question_open(tmp_path, photo_share, decoder, monkeypatch, outcome):
    path = _raw(tmp_path)

    class Dropping:
        def __init__(self, *args):
            self.file = open(*args)

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            self.file.close()

        def fileno(self):
            return self.file.fileno()

        def read(self):
            if outcome == "error":
                raise OSError(5, "Input/output error")
            return b""

    monkeypatch.setattr(decode_failures, "open", Dropping, raising=False)
    assert not decode_failures.decode_failure_is_lasting(path)
    assert decoder.read == []


def test_an_embedded_preview_counts_unless_a_full_size_image_was_needed(tmp_path, photo_share, decoder):
    """A camera format libraw cannot decode still shows through its preview."""
    path = _raw(tmp_path)
    decoder.size, decoder.preview = None, (1620, 1080)
    assert not decode_failures.decode_failure_is_lasting(path)
    assert decode_failures.decode_failure_is_lasting(path, (6000, 4000))
    # A 16:9 preview of a 3:2 sensor is full size along one edge only.
    decoder.preview = (6000, 3376)
    assert decode_failures.decode_failure_is_lasting(path, (6000, 4000))
    decoder.preview = None
    assert decode_failures.decode_failure_is_lasting(path)
    # The sensor can be a few pixels larger or smaller than the catalog says.
    decoder.size = (4000, 5990)
    assert not decode_failures.decode_failure_is_lasting(path, (6000, 4000))
    assert not decode_failures.decode_failure_is_lasting(path, (None, None))


def test_a_file_on_this_computer_is_not_read_again(tmp_path, decoder, monkeypatch):
    import volume_reachability

    monkeypatch.setattr(volume_reachability, "mount_root_candidates_checked", lambda path: ([], True))
    assert decode_failures.decode_failure_is_lasting(_raw(tmp_path))
    assert decoder.read == []


@pytest.mark.parametrize("drive, lasting", [("C:/", True), ("Z:/", False)])
def test_the_windows_system_drive_counts_as_this_computer(tmp_path, photo_share, decoder, monkeypatch, drive, lasting):
    """Every Windows path has a drive letter, so each one looks like a mount."""
    import volume_reachability

    monkeypatch.setenv("SYSTEMDRIVE", "C:")
    monkeypatch.setattr(volume_reachability, "mount_root_candidates_checked", lambda path: ([drive], True))
    assert decode_failures.decode_failure_is_lasting(_raw(tmp_path)) == lasting


def test_jpegs_are_checked_too(tmp_path, photo_share):
    path = tmp_path / "bird.jpg"
    Image.effect_noise((64, 48), 90).convert("RGB").save(path)
    assert not decode_failures.decode_failure_is_lasting(str(path), (64, 48))
    path.write_bytes(path.read_bytes()[:400])
    assert decode_failures.decode_failure_is_lasting(str(path), (64, 48))


@pytest.mark.parametrize("content, marked", [(b"healthy bytes", False), (b"damaged", True)])
def test_a_scan_marks_only_damaged_files(db, tmp_path, photo_share, decoder, monkeypatch, content, marked):
    from scanner import backfill_working_copies, working_copy_batch

    path = _raw(tmp_path, content)
    pid = _photo(db, path)
    monkeypatch.setattr(working_copy_batch, "extract_working_copy", lambda *args, **kwargs: False)
    backfill_working_copies(db, str(tmp_path / "vireo"))
    assert (db.photos.get(pid)["working_copy_failed_at"] is not None) == marked
