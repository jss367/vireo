"""Exercise the full backup lifecycle, including failures after a successful write."""

import hashlib
import json
import os
import re
from pathlib import Path
from types import SimpleNamespace

import capture_time
import capture_time_verification as verification
import metadata
import pytest
import schema
from cache_identity import detector_input
from job_summaries import describe_result
from PIL import Image
from services import photo_ingest, workspace_folders

BEFORE = "2026:12:06 02:30:09"
AFTER = "2026:12:06 07:30:09"
LONG_LIST = "[Minor] Extracted only 1000 crs:RetouchAreasMasksDabs items. Ignore minor errors to extract all"


def tags(corrected):
    return {
        "DateTimeOriginal": AFTER if corrected else BEFORE,
        "SubSecTimeOriginal": "06",
        **{tag: "-03:00" if corrected else "-08:00" for tag in verification.OFFSETS},
    }


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def backup(path):
    return path.with_name(path.name + "_original")


def correct(db, ids, keep=False, **options):
    return capture_time.adjust_capture_time(
        db, ids, mode="preserve_instant", target_offset="-03:00", keep_backups=keep, **options,
    )


def add(db, fid, path):
    pid = photo_ingest.add_photo(
        db, fid, path.name, path.suffix, path.stat().st_size, path.stat().st_mtime,
        timestamp="2026-12-06T02:30:09.060000", file_hash=digest(path),
    )
    with db.transaction():
        db.conn.execute("UPDATE photos SET exif_data=? WHERE id=?", (json.dumps({"EXIF": tags(False)}), pid))
    return pid


@pytest.mark.parametrize("keep", [False, True])
def test_real_exiftool_history_and_backup_policy(app_and_db, tmp_path, keep):
    if not metadata.find_exiftool():
        pytest.skip("ExifTool is required for the physical JPEG rewrite")
    app, db = app_and_db
    path = tmp_path / "test.jpg"
    exif = Image.Exif()
    exif[306] = BEFORE
    exif[0x8769] = {0x9003: BEFORE, 0x9004: BEFORE, 0x9011: "-08:00", 0x9291: "06"}
    Image.new("RGB", (32, 24), "navy").save(path, exif=exif)
    old_hash = digest(path)
    pid = add(db, workspace_folders.add_folder(db, str(tmp_path), name="Trip"), path)
    result = correct(db, [pid], keep)
    assert result["updated"] == result["verified_files"] == 1, result
    assert result["backup_files"] is keep
    assert result["backups_removed"] == int(not keep)
    assert backup(path).exists() == keep
    if keep:
        assert digest(backup(path)) == old_hash
    assert digest(path) != old_hash
    response = app.test_client().post("/api/library/inspector", json={
        "view": {"version": 1, "source": {"kind": "library"}}, "metadata_id": pid,
    })
    assert response.status_code == 200, response.get_json()
    history, = response.get_json()["capture_time_history"]
    assert history["filename"] == path.name
    assert (history["before_time"], history["before_offset"]) == ("2026-12-06T02:30:09.060000", "-08:00")
    assert (history["after_time"], history["after_offset"]) == ("2026-12-06T07:30:09.060000", "-03:00")
    assert (history["before_hash"], history["after_hash"]) == (old_hash, digest(path))
    assert history["after_hash"] == db.photos.capture_time_sources([pid])[0]["file_hash"]


def test_real_exiftool_corrects_a_photo_with_a_long_retouching_list(db, tmp_path):
    if not metadata.find_exiftool():
        pytest.skip("ExifTool is required for the physical JPEG rewrite")
    dabs = [f"d 0.{number:06d} 0.5" for number in range(1200)]
    xmp = (
        '<x:xmpmeta xmlns:x="adobe:ns:meta/"><rdf:RDF xmlns:rdf="http://www.w3.org/1999/02/22-rdf-syntax-ns#">'
        '<rdf:Description rdf:about="" xmlns:crs="http://ns.adobe.com/camera-raw-settings/1.0/"><crs:Dabs><rdf:Seq>'
        + "".join(f"<rdf:li>{dab}</rdf:li>" for dab in dabs)
        + "</rdf:Seq></crs:Dabs></rdf:Description></rdf:RDF></x:xmpmeta>"
    )
    path = tmp_path / "retouched.jpg"
    exif = Image.Exif()
    exif[306] = BEFORE
    exif[0x8769] = {0x9003: BEFORE, 0x9004: BEFORE, 0x9011: "-08:00", 0x9291: "06"}
    Image.new("RGB", (32, 24), "navy").save(path, exif=exif, xmp=xmp.encode())
    fields = verification._read_evidence(metadata.find_exiftool(), str(path))
    assert any("Extracted only 1000 crs:Dabs items" in str(value) for value in fields.values())
    pid = add(db, workspace_folders.add_folder(db, str(tmp_path), name="Trip"), path)
    result = correct(db, [pid])
    assert result["updated"] == result["verified_files"] == result["backups_removed"] == 1, result
    with Image.open(path) as image:
        corrected = image.info["xmp"].decode()
    assert re.findall("<rdf:li>(.*?)</rdf:li>", corrected) == dabs


@pytest.fixture
def batch(db, tmp_path, monkeypatch):
    """Only ExifTool is simulated. Exercise both reads, real disk I/O and catalog transactions."""
    fid = workspace_folders.add_folder(db, str(tmp_path), name="Trip")
    paths = [tmp_path / name for name in ("first.nef", "second.nef")]
    for path in paths:
        path.write_bytes(path.name.encode())
    ids = [add(db, fid, path) for path in paths]
    state = SimpleNamespace(db=db, paths=paths, ids=ids, written=[], overrides={})

    def run(cmd, **kw):
        files = [Path(p) for p in cmd[cmd.index("--") + 1:]]
        if "-ImageDataHash" in cmd:
            path, = files
            edited = path in state.written
            values = {"SourceFile": str(path), "File:ImageDataHash": "a" * 64,
                      "PreviewIFD:PreviewImage": "base64:YWJj",
                      **{"ExifIFD:" + k: v for k, v in tags(edited).items()}}
            values.update(state.overrides.get((path, edited), {}))
            return SimpleNamespace(returncode=0, stdout=json.dumps([values]).encode())
        assert "-overwrite_original" not in cmd
        for path in files:
            path.rename(backup(path))
            path.write_bytes(b"edited " + path.name.encode())
            state.written.append(path)
        return SimpleNamespace(returncode=0, stdout="", stderr="")

    monkeypatch.setattr(metadata, "find_exiftool", lambda: "exiftool")
    monkeypatch.setattr(capture_time, "subprocess", SimpleNamespace(run=run, TimeoutExpired=TimeoutError))
    monkeypatch.setattr(verification, "subprocess", SimpleNamespace(run=run))
    monkeypatch.setattr(capture_time, "extract_metadata", lambda files: {files[0]: {"EXIF": tags(True)}})
    return state


@pytest.mark.parametrize("change", [
    {"File:ImageDataHash": "b" * 64}, {"File:ImageDataHash": ""},
    {"PreviewIFD:PreviewImage": "base64:ZGVm"}, {"ExifIFD:DateTimeOriginal": BEFORE},
    {"ExifIFD:OffsetTimeDigitized": "-08:00"}, {"ExifIFD:SubSecTimeOriginal": "60"},
    {"ExifTool:Warning": "Truncated data"}, {"IFD0:Copy2:DateTimeOriginal": AFTER},
    {"ExifTool:Warning": LONG_LIST},
])
def test_second_file_fails_verification_retains_whole_batch(batch, change):
    batch.overrides[batch.paths[1], True] = change
    result = correct(batch.db, batch.ids)
    assert result["failed"] == result["updated"] == result["verified_files"] == 1, result
    assert result["backups_removed"] == 0 and result["backup_files"]
    for path in batch.paths:
        assert backup(path).read_bytes() == path.name.encode()
    assert batch.db.photos.capture_time_history(batch.ids[0])
    assert not batch.db.photos.capture_time_history(batch.ids[1])
    assert batch.db.photos.get(batch.ids[1])["timestamp"] == "2026-12-06T02:30:09.060000"


def test_a_long_list_warning_hides_no_other_warning(batch):
    first, second = batch.paths
    for edited in (False, True):
        batch.overrides[first, edited] = {"ExifTool:Warning": LONG_LIST}
        batch.overrides[second, edited] = {
            "ExifTool:Warning": LONG_LIST, "ExifTool:Copy1:Warning": "[minor] Possibly incorrect maker notes offsets"}
    result = correct(batch.db, batch.ids)
    assert result["failed"] == result["updated"] == 1, result
    assert "maker notes" in result["failures"][0]["error"]
    assert batch.written == [first]


@pytest.mark.parametrize("reason", ["existing backup", "disk changed", "unsupported", "time changed", "offset changed"])
def test_failed_preflight_does_not_write(batch, reason):
    path = batch.paths[0]
    if reason == "existing backup":
        backup(path).write_bytes(b"prior recovery")
    elif reason == "disk changed":
        path.write_bytes(b"edited outside Vireo")
    elif reason == "unsupported":
        batch.overrides[path, False] = {"File:ImageDataHash": ""}
    elif reason == "time changed":
        batch.overrides[path, False] = {"ExifIFD:DateTimeOriginal": AFTER}
    else:
        batch.overrides[path, False] = {"ExifIFD:OffsetTimeOriginal": "-07:00"}
    result = correct(batch.db, batch.ids[:1])
    assert result["failed"] == 1 and not batch.written, result
    assert result["backup_files"] == (reason == "existing backup")
    assert not batch.db.photos.capture_time_history(batch.ids[0])
    if reason == "existing backup":
        assert backup(path).read_bytes() == b"prior recovery"


@pytest.mark.parametrize("failure", ["archive", "metadata", "history", "moved"])
def test_failure_during_or_after_write_does_not_publish_new_baseline(batch, monkeypatch, failure):
    db, pid, path = batch.db, batch.ids[0], batch.paths[0]
    old = digest(path)
    if failure == "archive":
        original = verification.verify

        def verify(*args):
            backup(path).write_bytes(b"incorrect recovery bytes")
            return original(*args)

        monkeypatch.setattr(verification, "verify", verify)
    elif failure == "metadata":
        monkeypatch.setattr(capture_time, "extract_metadata", lambda files: {files[0]: {"EXIF": tags(False)}})
    elif failure == "moved":
        original = verification.verify

        def verify(*args):
            with db.transaction():
                db.conn.execute("UPDATE photos SET filename='moved.nef' WHERE id=?", (pid,))
            return original(*args)

        monkeypatch.setattr(verification, "verify", verify)
    else:
        db.conn.execute("""CREATE TRIGGER history_failure BEFORE INSERT ON capture_time_history
                           BEGIN SELECT RAISE(ABORT,'full'); END""")
    result = correct(db, [pid])
    assert result["failed"] == 1 and result["updated"] == 0 and backup(path).exists(), result
    assert db.photos.capture_time_sources([pid])[0]["file_hash"] == old
    assert db.photos.capture_time_history(pid) == []


@pytest.mark.parametrize("fail", [True, False])
def test_every_online_companion_is_checked_and_recorded(batch, fail):
    pid = batch.ids[0]
    companion = batch.paths[0].with_suffix(".jpg")
    companion.write_bytes(b"companion bytes")
    with batch.db.transaction():
        batch.db.conn.execute("UPDATE photos SET companion_path=? WHERE id=?", (companion.name, pid))
    if fail:
        batch.overrides[companion, True] = {"File:ImageDataHash": "f" * 64}
    result = correct(batch.db, [pid])
    assert result["failed"] == int(fail), result
    assert result["verified_files"] == result["backups_removed"] == (0 if fail else 2)
    assert backup(companion).exists() == backup(batch.paths[0]).exists() == fail
    assert {r["filename"] for r in batch.db.photos.capture_time_history(pid)} == (
        set() if fail else {companion.name, batch.paths[0].name}
    )


@pytest.mark.parametrize("condition", [
    "cancel", "new backup", "changed original", "permission error",
    "same-size backup edit", "same-size original edit",
])
def test_cleanup_stops_and_reports_unexpected_changes(batch, monkeypatch, condition):
    cancelled = False
    if condition.startswith("same-size"):
        # Exercise the digest check even on systems where ctime changes on write.
        identity = verification._identity
        monkeypatch.setattr(verification, "_identity", lambda path: identity(path)[:-1])

    def progress(i, total, filename):
        nonlocal cancelled
        assert all(backup(p).exists() for p in batch.paths[:i])
        if i == total:
            if condition == "cancel":
                cancelled = True
            elif condition == "new backup":
                backup(batch.paths[-1]).write_bytes(b"replaced by another program")
            elif condition == "changed original":
                batch.paths[-1].write_bytes(b"external update")
            elif condition.startswith("same-size"):
                path = batch.paths[-1]
                if condition == "same-size backup edit":
                    path = backup(path)
                info = path.stat()
                with path.open("r+b") as stream:
                    first = stream.read(1)
                    stream.seek(0)
                    stream.write(bytes([first[0] ^ 1]))
                os.utime(path, ns=(info.st_atime_ns, info.st_mtime_ns))
            else:
                def locked(path):
                    raise PermissionError("locked")

                monkeypatch.setattr(verification.os, "unlink", locked)

    result = correct(batch.db, batch.ids, cancel_check=lambda: cancelled, progress_callback=progress)
    assert result["updated"] == result["verified_files"] == 2, result
    assert result["backups_removed"] == 0 and all(backup(p).exists() for p in batch.paths)
    if not cancelled:
        assert result["cleanup_error"]
        assert "cleanup stopped" in describe_result("capture-time", result)["summary"]


@pytest.mark.parametrize("online", ["both files", "companion only"])
def test_a_companion_at_another_moment_is_refused_before_either_file_changes(batch, online):
    pid, raw = batch.ids[0], batch.paths[0]
    companion = raw.with_suffix(".jpg")
    companion.write_bytes(b"companion bytes")
    with batch.db.transaction():
        batch.db.conn.execute("UPDATE photos SET companion_path=? WHERE id=?", (companion.name, pid))
    if online == "companion only":
        raw.unlink()
    batch.overrides[companion, False] = {"ExifIFD:DateTimeOriginal": "2026:12:06 05:30:09"}
    result = correct(batch.db, [pid])
    assert result["failed"] == 1 and not batch.written, result
    error = result["failures"][0]["error"]
    assert str(companion) in error and "Neither file was changed" in error
    assert "2026-12-06 05:30:09 -08:00" in error and "2026-12-06 02:30:09 -08:00" in error


def test_interrupted_place_review_keeps_completed_copy_and_skips_pending_writes(batch):
    result = correct(batch.db, batch.ids, review_interrupted=lambda: bool(batch.written))
    assert result["updated"] == result["failed"] == 1
    assert len(batch.written) == 1 and backup(batch.written[0]).exists()
    assert "Review" in result["failures"][0]["error"]


FOCUS = [0.5, 0.5, 0.1, 0.1]


def stamp(db, pid, file_hash, focus=None):
    db.model_runs.record_detector_run(
        pid, "megadetector-v6", 0, runtime_fingerprint="rt",
        input_fingerprint=detector_input(file_hash, focus)[1],
    )


def stamps(db):
    return dict(db.conn.execute("SELECT photo_id, input_fingerprint FROM detector_runs").fetchall())


@pytest.mark.parametrize("focus", [None, FOCUS], ids=["without focus", "with focus"])
def test_corrected_photo_keeps_its_detector_run(batch, monkeypatch, focus):
    monkeypatch.setattr("focus_point.focus_area_json", lambda exif: json.dumps(FOCUS) if exif else None)
    for pid, path in zip(batch.ids, batch.paths, strict=True):
        stamp(batch.db, pid, digest(path), focus)
    assert correct(batch.db, batch.ids)["updated"] == 2
    assert stamps(batch.db) == {
        pid: detector_input(digest(path), focus)[1] for pid, path in zip(batch.ids, batch.paths, strict=True)
    }


def test_correction_leaves_an_already_stale_run_stale(batch):
    stamp(batch.db, batch.ids[0], "c" * 64)
    assert correct(batch.db, batch.ids[:1])["updated"] == 1
    assert stamps(batch.db) == {batch.ids[0]: detector_input("c" * 64, None)[1]}
    assert batch.db.model_runs.stale_detector_input_ids(batch.ids[:1]) == {batch.ids[0]}


def test_failed_correction_leaves_the_detector_run_alone(batch):
    batch.overrides[batch.paths[0], True] = {"File:ImageDataHash": "b" * 64}
    before = digest(batch.paths[0])
    stamp(batch.db, batch.ids[0], before)
    assert correct(batch.db, batch.ids[:1])["failed"] == 1
    assert stamps(batch.db) == {batch.ids[0]: detector_input(before, None)[1]}


def test_upgrade_recovers_runs_from_earlier_corrections(batch):
    """Follow two corrections back, and ignore a companion file's correction."""
    db, (twice, companion) = batch.db, batch.ids
    current = digest(batch.paths[0])
    stamp(db, twice, "a" * 64)
    stamp(db, companion, "d" * 64)
    with db.transaction():
        for pid, name, before, after in (
            (twice, "first.nef", "a" * 64, "b" * 64), (twice, "first.nef", "b" * 64, current),
            (companion, "second.jpg", "d" * 64, "e" * 64),
        ):
            db.photos.record_capture_time(pid, "2026-12-31", name, BEFORE, "-08:00", AFTER, "-03:00", before, after)
    db.conn.execute("PRAGMA user_version=93")
    schema._apply_pending(db.conn)
    assert stamps(db) == {
        twice: detector_input(current, None)[1], companion: detector_input("d" * 64, None)[1],
    }
    assert db.model_runs.stale_detector_input_ids(batch.ids) == {companion}
