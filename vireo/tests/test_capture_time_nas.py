"""Capture-time corrections sent to a NAS as changes over SSH.

The fake ``ssh`` runs the real NAS program against a local folder. The share
is a symlink to that folder, so the catalog and the NAS name files differently.
Only ExifTool is simulated.
"""

import base64
import errno
import hashlib
import json
import os
import random
import stat
import sys
from pathlib import Path
from types import SimpleNamespace

import capture_time
import capture_time_nas
import capture_time_verification as verification
import config as cfg
import file_delta
import metadata
import pytest
from fake_nas import write_fake_ssh
from import_job.remote_view import _REMOTE_PROGRAM, DestinationUnavailable, RemoteDestination, RemoteToolError
from job_summaries import describe_result
from move.remote import ssh_base_args
from services import photo_ingest, workspace_folders

pytestmark = pytest.mark.skipif(sys.platform == "win32", reason="the fake NAS needs a POSIX shell")

BEFORE, AFTER = "2026:12:06 02:30:09", "2026:12:06 07:30:09"
IMAGE = random.Random(7).randbytes(200_000)


def photo_bytes(date, offset, image=IMAGE):
    return f"{date}|{offset}|".encode() + image


def sha(data):
    return hashlib.sha256(data).hexdigest()


def backup(path):
    return path.with_name(path.name + "_original")


def tags(data):
    date, offset, _ = data.split(b"|", 2)
    return {"DateTimeOriginal": date.decode(), **dict.fromkeys(verification.OFFSETS, offset.decode())}


@pytest.fixture
def nas(tmp_path, monkeypatch):
    """Two cataloged RAWs on a NAS, and an ExifTool that rewrites whole files."""
    root = tmp_path / "volume1"
    (root / "trip").mkdir(parents=True)
    mount = tmp_path / "share"
    mount.symlink_to(root)
    target = {
        "id": "nas", "name": "Test NAS", "host": "nas.local", "user": "me", "port": 22, "ssh_key": "",
        "remote_path": str(root), "mount_path": str(mount), "bwlimit_kbps": 0, "ssh_bin": write_fake_ssh(tmp_path),
    }
    monkeypatch.setattr(cfg, "get_remote_targets", lambda: [target])
    edited = []

    def run(cmd, **_kw):
        files = [Path(p) for p in cmd[cmd.index("--") + 1:]]
        if "-ImageDataHash" in cmd:
            data = files[0].read_bytes()
            row = {"SourceFile": str(files[0]), "File:ImageDataHash": sha(data.split(b"|", 2)[2]),
                   **{"ExifIFD:" + k: v for k, v in tags(data).items()}}
            return SimpleNamespace(returncode=0, stdout=json.dumps([row]).encode())
        for path in files:
            edited.append(path)
            image = path.read_bytes().split(b"|", 2)[2]
            path.rename(backup(path))
            path.write_bytes(photo_bytes(AFTER, "-03:00", image))
        return SimpleNamespace(returncode=0, stdout="", stderr="")

    monkeypatch.setattr(metadata, "find_exiftool", lambda: "exiftool")
    monkeypatch.setattr(capture_time, "subprocess", SimpleNamespace(run=run, TimeoutExpired=TimeoutError))
    monkeypatch.setattr(verification, "subprocess", SimpleNamespace(run=run))
    monkeypatch.setattr(capture_time, "extract_metadata", lambda files: {
        files[0]: {"EXIF": tags(Path(files[0]).read_bytes()),
                   "File": {"FileName": "local", "Directory": "/tmp/local", "FileType": "NEF"}}})
    return SimpleNamespace(root=root, trip=root / "trip", mount=mount, target=target, edited=edited,
                           files=capture_time_nas.NasFiles(sleep=lambda _s: None))


@pytest.fixture
def photos(db, nas):
    fid = workspace_folders.add_folder(db, str(nas.mount / "trip"), name="Trip")
    ids = []
    for index, name in enumerate(("one.NEF", "two.NEF")):
        path = nas.trip / name
        path.write_bytes(photo_bytes(BEFORE, "-08:00", IMAGE + bytes([index])))
        path.chmod(0o640)
        ids.append(photo_ingest.add_photo(
            db, fid, name, ".nef", path.stat().st_size, path.stat().st_mtime,
            timestamp="2026-12-06T02:30:09", file_hash=sha(path.read_bytes())))
        with db.transaction():
            db.conn.execute("UPDATE photos SET exif_data=? WHERE id=?",
                            (json.dumps({"EXIF": tags(path.read_bytes())}), ids[-1]))
    return ids


def correct(db, nas, ids, keep=True):
    return capture_time.adjust_capture_time(
        db, ids, mode="preserve_instant", target_offset="-03:00", keep_backups=keep, nas=nas.files)


def row(db, pid):
    return db.conn.execute("SELECT * FROM photos WHERE id=?", (pid,)).fetchone()


@pytest.mark.parametrize("keep", [True, False])
def test_nas_photos_are_corrected_by_sending_only_changes(db, nas, photos, keep):
    originals = {path: path.read_bytes() for path in nas.trip.iterdir()}
    result = correct(db, nas, photos, keep)
    assert (result["updated"], result["failed"], result["verified_files"]) == (2, 0, 2), result
    assert result["backups_removed"] == (0 if keep else 2), result
    # ExifTool only ever touched temporary copies, and they are gone.
    assert len(nas.edited) == 2
    assert not any(path.is_relative_to(nas.root) or path.is_relative_to(nas.mount) or path.exists()
                   for path in nas.edited)
    for path, data in originals.items():
        assert tags(path.read_bytes())["DateTimeOriginal"] == AFTER
        assert path.read_bytes().endswith(data[-100_000:])
        assert stat.S_IMODE(path.stat().st_mode) == 0o640
        assert backup(path).exists() == keep
        if keep:
            assert backup(path).read_bytes() == data
    assert not [name for name in os.listdir(nas.trip) if name.startswith(".vireo")]
    assert result["nas_files"] == 2
    assert result["nas_file_bytes"] > 400_000
    assert result["nas_sent_bytes"] < 1000


def test_the_catalog_records_the_nas_file_not_the_local_copy(db, nas, photos):
    correct(db, nas, photos)
    path = nas.trip / "one.NEF"
    found = row(db, photos[0])
    assert found["file_hash"] == sha(path.read_bytes())
    assert found["file_size"] == path.stat().st_size
    assert abs(found["file_mtime"] - path.stat().st_mtime) < 1e-6
    assert found["timestamp"] == "2026-12-06T07:30:09"
    described = json.loads(found["exif_data"])["File"]
    assert (described["FileName"], described["Directory"]) == ("one.NEF", str(nas.mount / "trip"))
    assert (described["FileSize"], described["FileType"]) == (path.stat().st_size, "NEF")
    names = [r["filename"] for r in db.photos.capture_time_history(photos[0])]
    assert names == ["one.NEF"]


def test_a_pair_is_verified_before_either_nas_file_changes(db, nas, photos, monkeypatch):
    jpeg = nas.trip / "one.JPG"
    jpeg.write_bytes(photo_bytes(BEFORE, "-08:00", b"jpeg" * 500))
    with db.transaction():
        db.conn.execute("UPDATE photos SET companion_path='one.JPG' WHERE id=?", (photos[0],))
    verify, calls = verification.verify, []

    def second_fails(*args):
        calls.append(args)
        if len(calls) == 2:
            raise ValueError("Capture-time verification failed for EXIF:CreateDate")
        return verify(*args)

    before = {path: path.read_bytes() for path in nas.trip.iterdir()}
    monkeypatch.setattr(verification, "verify", second_fails)
    result = correct(db, nas, photos[:1])
    assert (result["updated"], result["failed"]) == (0, 1)
    assert {path: path.read_bytes() for path in nas.trip.iterdir()} == before
    assert result["backup_files"] is False

    monkeypatch.setattr(verification, "verify", verify)
    result = correct(db, nas, photos[:1])
    assert (result["updated"], result["verified_files"]) == (1, 2), result
    assert backup(jpeg).read_bytes() == before[jpeg]


def test_errors_name_the_photo_and_an_existing_backup_is_never_replaced(db, nas, photos):
    backup(nas.trip / "one.NEF").write_bytes(b"from another program")
    (nas.trip / "two.NEF").write_bytes(photo_bytes(BEFORE, "-08:00", b"edited elsewhere"))
    result = correct(db, nas, photos)
    assert (result["updated"], result["failed"]) == (0, 2)
    first, second = (f["error"] for f in result["failures"])
    assert "Existing backup at " + str(nas.mount / "trip/one.NEF") in first
    assert str(nas.mount / "trip/two.NEF") in second and "Rescan" in second
    assert backup(nas.trip / "one.NEF").read_bytes() == b"from another program"
    assert nas.edited == []


def test_files_outside_the_nas_are_rewritten_where_they_are(db, nas, photos, tmp_path):
    local = tmp_path / "elsewhere"
    local.mkdir()
    assert not nas.files.covers([str(local / "a.NEF")])
    assert not nas.files.covers([str(nas.mount / "trip/one.NEF"), str(local / "a.NEF")])
    assert nas.files.report() == {}


@pytest.mark.parametrize("mode", ["down", "denied"])
def test_an_unreachable_nas_falls_back_to_the_share_and_says_why(db, nas, photos, monkeypatch, mode):
    monkeypatch.setenv("FAKE_SSH_MODE", mode)
    monkeypatch.setattr(capture_time_nas, "mounted_from", lambda _path: None)
    result = correct(db, nas, photos)
    assert result["updated"] == 2, result
    assert {path.parent for path in nas.edited} == {nas.mount / "trip"}
    assert "nas_files" not in result
    assert result["share_files"] == 2
    details = describe_result("capture-time", result)["details"]
    assert any("2 files sent whole through the network share" in d and "Test NAS could not be used over SSH" in d
               for d in details)


def test_a_file_the_share_did_not_rewrite_is_not_counted_as_sent(db, nas, photos, monkeypatch):
    monkeypatch.setattr(capture_time_nas, "resolve_ssh_bin", lambda _configured: None)
    backup(nas.trip / "one.NEF").write_bytes(b"an earlier backup")
    result = correct(db, nas, photos)
    assert (result["updated"], result["failed"], result["share_files"]) == (1, 1, 1), result
    result = capture_time.adjust_capture_time(
        db, photos[:1], mode="preserve_instant", target_offset="-03:00", nas=capture_time_nas.NasFiles())
    details = describe_result("capture-time", result)["details"]
    assert result["share_files"] == 0
    assert any("No files were corrected through the network share" in d and "no ssh program" in d for d in details)


def test_the_summary_says_how_much_was_sent(db, nas, photos):
    details = describe_result("capture-time", correct(db, nas, photos))["details"]
    line, = [d for d in details if "over SSH" in d]
    assert line.startswith("2 files corrected on the NAS over SSH, sending ")


def test_a_share_mounted_from_another_address_is_used_with_the_known_key(nas, monkeypatch):
    tried = []

    def stat_paths(self, paths):
        tried.append(dict(self._remote))
        if self._remote["host"] == "nas.local":
            raise DestinationUnavailable("could not resolve hostname")
        return {path: object() for path in paths}

    monkeypatch.setattr(RemoteDestination, "stat_paths", stat_paths)
    monkeypatch.setattr(capture_time_nas, "mounted_from", lambda _path: "100.64.0.9")
    assert nas.files.covers([str(nas.mount / "trip/one.NEF")])
    assert [spec["host"] for spec in tried] == ["nas.local", "100.64.0.9"]
    options = ssh_base_args(tried[1])
    assert "HostKeyAlias=nas.local" in options
    assert "StrictHostKeyChecking=yes" in options
    assert "StrictHostKeyChecking=accept-new" in ssh_base_args(tried[0])


def test_a_busy_link_at_the_start_does_not_condemn_the_whole_job(nas, monkeypatch):
    found = iter([None, "100.64.0.9"])

    def stat_paths(self, paths):
        if self._remote["host"] == "nas.local":
            raise DestinationUnavailable("could not resolve hostname")
        return {path: object() for path in paths}

    monkeypatch.setattr(RemoteDestination, "stat_paths", stat_paths)
    monkeypatch.setattr(capture_time_nas, "mounted_from", lambda _path: next(found))
    assert nas.files.covers([str(nas.mount / "trip/one.NEF")])
    assert nas.files.report() == {}


@pytest.mark.parametrize("finished", [True, False])
def test_a_dropped_connection_is_retried_without_repeating_finished_work(db, nas, photos, monkeypatch, finished):
    rewrite, calls = RemoteDestination.rewrite, []

    def drop_first(self, *args, **options):
        calls.append(options["resume"])
        if len(calls) == 1:
            if finished:
                rewrite(self, *args, **options)
            raise DestinationUnavailable("connection reset")
        return rewrite(self, *args, **options)

    original = (nas.trip / "one.NEF").read_bytes()
    monkeypatch.setattr(RemoteDestination, "rewrite", drop_first)
    result = correct(db, nas, photos[:1])
    assert (result["updated"], calls) == (1, [False, True]), result
    assert backup(nas.trip / "one.NEF").read_bytes() == original
    assert row(db, photos[0])["file_hash"] == sha((nas.trip / "one.NEF").read_bytes())


def test_a_lost_connection_reports_the_backup_it_may_have_left(db, nas, photos, monkeypatch):
    def lost(self, *args, **options):
        raise DestinationUnavailable("connection reset")

    monkeypatch.setattr(RemoteDestination, "rewrite", lost)
    result = correct(db, nas, photos[:1], keep=False)
    assert (result["updated"], result["failed"], result["backup_files"]) == (0, 1, True)


def test_cleanup_keeps_every_backup_when_a_nas_file_changed(db, nas, photos, monkeypatch):
    finish = capture_time._finish_backups

    def change_first(*args):
        (nas.trip / "two.NEF").write_bytes(b"edited since")
        return finish(*args)

    monkeypatch.setattr(capture_time, "_finish_backups", change_first)
    result = correct(db, nas, photos, keep=False)
    assert result["backups_removed"] == 0
    assert "changed after verification" in result["cleanup_error"]
    assert backup(nas.trip / "one.NEF").exists() and backup(nas.trip / "two.NEF").exists()


@pytest.mark.parametrize("edited", [True, False])
def test_the_catalog_keeps_the_old_time_when_the_nas_file_was_edited_after_the_swap(
        db, nas, photos, monkeypatch, edited):
    before = dict(row(db, photos[0]))
    read = capture_time.extract_metadata

    def edited_meanwhile(files):
        file = nas.trip / "one.NEF"
        was = file.stat()
        file.write_bytes(bytes(was.st_size) if edited else file.read_bytes())
        os.utime(file, ns=(was.st_atime_ns, was.st_mtime_ns))
        return read(files)

    monkeypatch.setattr(capture_time, "extract_metadata", edited_meanwhile)
    result = correct(db, nas, photos[:1], keep=False)
    assert result["updated"] == (not edited), result
    assert (dict(row(db, photos[0])) == before) == edited
    if edited:
        assert "changed after verification" in result["failures"][0]["error"]
        assert backup(nas.trip / "one.NEF").exists()


def test_an_edit_while_a_touched_file_is_reread_is_noticed(db, nas, photos, monkeypatch):
    file, hash_files, read = nas.trip / "one.NEF", RemoteDestination.hash_files, capture_time.extract_metadata

    def rewrite_in_place(data):
        was = file.stat()
        file.write_bytes(data)
        os.utime(file, ns=(was.st_atime_ns, was.st_mtime_ns))

    def touched(files):
        rewrite_in_place(file.read_bytes())
        return read(files)

    def edited_after_reading(self, paths, **options):
        found = hash_files(self, paths, **options)
        rewrite_in_place(bytes(file.stat().st_size))
        return found

    monkeypatch.setattr(capture_time, "extract_metadata", touched)
    monkeypatch.setattr(RemoteDestination, "hash_files", edited_after_reading)
    before = dict(row(db, photos[0]))
    result = correct(db, nas, photos[:1])
    assert (result["updated"], result["failed"]) == (0, 1), result
    assert dict(row(db, photos[0])) == before


@pytest.fixture
def remote(nas):
    """One NAS file, its replacement, and a call that rewrites it."""
    path = nas.trip / "a b\tcé.NEF"
    old, new = photo_bytes(BEFORE, "-08:00"), photo_bytes(AFTER, "-03:00")
    path.write_bytes(old)
    view = RemoteDestination(nas.target, remote_root=str(nas.root), mount_root=str(nas.mount), idle_timeout=20)

    def rewrite(**options):
        options = {"before": sha(old), "after": sha(new), **options}
        pieces = options.pop("pieces", file_delta.describe_changes(old, new))
        return view.rewrite(str(path), str(backup(path)), pieces, **options)

    return SimpleNamespace(path=path, old=old, new=new, rewrite=rewrite, view=view)


def test_rewrite_keeps_the_original_file_itself_as_the_backup(remote):
    inode = remote.path.stat().st_ino
    entry, kept = remote.rewrite()
    assert remote.path.read_bytes() == remote.new
    assert backup(remote.path).read_bytes() == remote.old
    assert backup(remote.path).stat().st_ino == inode
    assert (entry.size, entry.mtime_ns) == (len(remote.new), remote.path.stat().st_mtime_ns)
    assert (kept.size, kept.mtime_ns) == (len(remote.old), backup(remote.path).stat().st_mtime_ns)


@pytest.mark.parametrize(("options", "message"), [
    ({"before": "0" * 64}, "changed after it was read"),
    ({"after": "0" * 64}, "did not match the verified one"),
    ({"pieces": [(0, 10**9)]}, "shorter than expected"),
])
def test_rewrite_refuses_and_leaves_the_original(remote, options, message):
    with pytest.raises(OSError, match=message):
        remote.rewrite(**options)
    assert remote.path.read_bytes() == remote.old
    assert os.listdir(remote.path.parent) == [remote.path.name]


@pytest.mark.parametrize("resume", [False, True])
def test_rewrite_never_takes_another_backup_for_its_own(remote, resume):
    backup(remote.path).write_bytes(b"someone else's")
    with pytest.raises(OSError, match="_original is already beside it"):
        remote.rewrite(resume=resume)
    assert remote.path.read_bytes() == remote.old
    assert backup(remote.path).read_bytes() == b"someone else's"


def test_rewrite_refuses_a_symlink(remote, tmp_path):
    elsewhere = tmp_path / "elsewhere.NEF"
    remote.path.rename(elsewhere)
    remote.path.symlink_to(elsewhere)
    with pytest.raises(OSError, match="not a regular file"):
        remote.rewrite()
    assert elsewhere.read_bytes() == remote.old


def test_rewrite_resumes_between_the_backup_and_the_swap(remote):
    os.link(remote.path, backup(remote.path))
    remote.rewrite(resume=True)
    assert (remote.path.read_bytes(), backup(remote.path).read_bytes()) == (remote.new, remote.old)
    entry, _ = remote.rewrite(resume=True)
    assert entry.size == len(remote.new)


@pytest.mark.parametrize(("changed", "message"), [(None, None), ("photo", "changed"), ("backup", "changed"),
                                                   ("gone", "missing")])
def test_a_backup_is_removed_only_while_both_files_hold_what_was_verified(remote, changed, message):
    remote.rewrite()
    kept = backup(remote.path)
    if changed == "gone":
        kept.unlink()
    elif changed:
        # Same size and modification time, which a listing cannot tell apart.
        file = kept if changed == "backup" else remote.path
        was = file.stat()
        file.write_bytes(bytes(reversed(file.read_bytes())))
        os.utime(file, ns=(was.st_atime_ns, was.st_mtime_ns))

    def remove():
        remote.view.remove_backup(str(remote.path), str(kept), before=sha(remote.old), after=sha(remote.new))

    if changed is None:
        remove()
        assert not kept.exists()
    else:
        with pytest.raises(OSError, match=message):
            remove()
        assert kept.exists() == (changed != "gone")


@pytest.fixture
def program(remote, monkeypatch):
    """The NAS program's own functions, so that a test can act between two steps."""
    names = {}
    exec(_REMOTE_PROGRAM.partition("op = sys.argv[1]")[0], names)
    temp = remote.path.with_name("temp")

    def rewrite(resume=False):
        try:
            return names["rewrite"](str(remote.path), str(backup(remote.path)), str(temp), {
                "before": sha(remote.old), "after": sha(remote.new), "resume": resume,
                "pieces": [base64.b64encode(remote.new).decode()]})
        finally:
            temp.unlink(missing_ok=True)

    def no_links(*_args, **_options):
        raise OSError(errno.EPERM, "no hard links")

    return SimpleNamespace(names=names, rewrite=rewrite, no_links=lambda: monkeypatch.setattr(os, "link", no_links))


@pytest.mark.parametrize("links", [True, False])
@pytest.mark.parametrize("during", ["back_up", "digest"])
def test_a_photo_saved_by_another_program_during_the_swap_is_kept(remote, program, links, during):
    if not links:
        program.no_links()
    step = program.names[during]

    def edited_after(path, *args):
        result = step(path, *args)
        if during == "back_up" or path == str(backup(remote.path)):
            edit = remote.path.with_name("edit")
            edit.write_bytes(b"someone's edit")
            os.replace(edit, remote.path)
        return result

    program.names[during] = edited_after
    assert program.rewrite() == "changed"
    assert remote.path.read_bytes() == b"someone's edit"
    assert backup(remote.path).read_bytes() == remote.old


@pytest.mark.parametrize("links", [True, False])
@pytest.mark.parametrize("step", ["build", "back_up", "digest"])
def test_an_edit_that_restores_size_and_time_is_not_overwritten(remote, program, links, step):
    if not links:
        program.no_links()
    run, edit = program.names[step], bytes(len(remote.old))

    def edited_after(path, *args):
        result = run(path, *args)
        if step != "digest" or path == str(backup(remote.path)):
            was = remote.path.stat()
            remote.path.write_bytes(edit)
            os.utime(remote.path, ns=(was.st_atime_ns, was.st_mtime_ns))
        return result

    program.names[step] = edited_after
    assert program.rewrite() == "changed"
    assert remote.path.read_bytes() == edit


@pytest.mark.parametrize("resume", [True, False])
@pytest.mark.parametrize("replaced", [True, False])
def test_a_backup_changed_during_the_swap_stops_it_and_is_kept(remote, program, resume, replaced):
    program.no_links()
    kept = backup(remote.path)
    if resume:
        kept.write_bytes(remote.old)
    digest, reads = program.names["digest"], []

    def changed_after_reading(path):
        result = digest(path)
        if path == str(kept):
            reads.append(path)
            if len(reads) == (2 if resume else 1):
                target = kept.with_name("other") if replaced else kept
                target.write_bytes(b"someone else's")
                if replaced:
                    os.replace(target, kept)
        return result

    program.names["digest"] = changed_after_reading
    assert program.rewrite(resume=resume) == "changed"
    assert remote.path.read_bytes() == remote.old
    assert kept.read_bytes() == b"someone else's"


@pytest.mark.parametrize("edited", ["photo", "backup"])
@pytest.mark.parametrize("replaced", [True, False])
def test_an_edit_while_cleanup_reads_the_files_keeps_the_backup(remote, program, edited, replaced):
    remote.rewrite()
    kept = backup(remote.path)
    file = remote.path if edited == "photo" else kept
    holds = program.names["holds"]

    def edited_after_reading(path, digest):
        result = holds(path, digest)
        if os.fsdecode(path) == str(file):
            was, target = file.stat(), file.with_name("edit") if replaced else file
            target.write_bytes(bytes(was.st_size))
            os.utime(target, ns=(was.st_atime_ns, was.st_mtime_ns))
            if replaced:
                os.replace(target, file)
        return result

    request = {"path": str(remote.path), "backup": str(kept), "before": sha(remote.old), "after": sha(remote.new)}
    assert program.names["rewritten"](remote.path, kept, request)
    program.names["holds"] = edited_after_reading
    assert program.names["drop_backup"](request) == "changed"
    assert kept.exists()


def test_without_hard_links_the_photo_never_loses_its_name(remote, program, monkeypatch):
    program.no_links()
    replace, seen = os.replace, []

    def watched(*args):
        seen.append((remote.path.read_bytes(), backup(remote.path).read_bytes()))
        replace(*args)

    monkeypatch.setattr(os, "replace", watched)
    monkeypatch.setattr(os, "rename", lambda *_args: pytest.fail("the photo was moved away"))
    assert program.rewrite() == "rewritten"
    assert seen == [(remote.old, remote.old)]
    assert (remote.path.read_bytes(), backup(remote.path).read_bytes()) == (remote.new, remote.old)


@pytest.mark.parametrize("links", [True, False])
def test_a_backup_made_during_the_swap_is_not_replaced(remote, program, links):
    if not links:
        program.no_links()
    build = program.names["build"]

    def backed_up_elsewhere(*args):
        build(*args)
        backup(remote.path).write_bytes(b"someone else's")

    program.names["build"] = backed_up_elsewhere
    with pytest.raises(FileExistsError):
        program.rewrite()
    assert remote.path.read_bytes() == remote.old
    assert backup(remote.path).read_bytes() == b"someone else's"


@pytest.mark.parametrize("finished_elsewhere", [True, False])
def test_a_failed_swap_removes_only_a_spare_backup(remote, program, monkeypatch, finished_elsewhere):
    def fail(temp, path):
        if finished_elsewhere:
            remote.path.unlink()
            remote.path.write_bytes(remote.new)
        raise OSError(errno.EIO, "failed")

    monkeypatch.setattr(os, "replace", fail)
    with pytest.raises(OSError, match="failed"):
        program.rewrite()
    assert backup(remote.path).exists() == finished_elsewhere
    assert remote.old in {path.read_bytes() for path in remote.path.parent.iterdir()}


@pytest.mark.parametrize("finished_elsewhere", [True, False])
def test_a_failed_backup_copy_is_removed_only_while_the_photo_is_the_original(
        remote, program, monkeypatch, finished_elsewhere):
    program.no_links()
    fsync, kept = os.fsync, backup(remote.path)

    def fail(fd):
        if not kept.exists():
            return fsync(fd)
        if finished_elsewhere:
            remote.path.with_name("other").write_bytes(remote.new)
            os.replace(remote.path.with_name("other"), remote.path)
        raise OSError(errno.EIO, "failed")

    monkeypatch.setattr(os, "fsync", fail)
    with pytest.raises(OSError, match="failed"):
        program.rewrite()
    assert kept.exists() == finished_elsewhere
    assert remote.old in {path.read_bytes() for path in remote.path.parent.iterdir()}


@pytest.mark.skipif(not os.path.isdir("/tmp"), reason="connections are shared through /tmp")
def test_a_connection_that_checks_the_saved_key_never_shares_an_unchecked_one(nas):
    def control_path(**extra):
        view = RemoteDestination({**nas.target, "host": "100.64.0.9", **extra},
                                 remote_root=str(nas.root), mount_root=str(nas.mount))
        return next(arg for arg in view._ssh_prefix() if arg.startswith("ControlPath="))

    paths = [control_path(), control_path(host_key_alias="nas.local"), control_path(host_key_alias="other.local")]
    assert len(set(paths)) == 3
    assert control_path(host_key_alias="nas.local") == paths[1]
    # ssh expands %C to 40 characters and adds 17 while it connects.
    assert all(len(path.partition("=")[2]) + 38 + 17 < 104 for path in paths)


@pytest.mark.parametrize("call", ["rewrite", "remove_backup"])
def test_a_repeated_call_waits_for_the_one_still_running(remote, call):
    import fcntl

    if call == "remove_backup":
        remote.rewrite()
    before = {path.name: path.read_bytes() for path in remote.path.parent.iterdir()}
    running = os.open(remote.path.parent, os.O_RDONLY)
    fcntl.flock(running, fcntl.LOCK_EX)
    remote.view.idle_timeout = 2

    def repeat():
        if call == "rewrite":
            remote.rewrite(resume=True)
        else:
            remote.view.remove_backup(
                str(remote.path), str(backup(remote.path)), before=sha(remote.old), after=sha(remote.new))

    try:
        with pytest.raises(DestinationUnavailable, match="did not answer"):
            repeat()
        assert {path.name: path.read_bytes() for path in remote.path.parent.iterdir()} == before
    finally:
        os.close(running)


def test_a_refused_retry_still_reports_the_backup_a_lost_attempt_made(db, nas, photos, monkeypatch):
    rewrite, calls = RemoteDestination.rewrite, []

    def lost_then_edited(self, path, *args, **options):
        calls.append(path)
        if len(calls) == 1:
            rewrite(self, path, *args, **options)
            Path(path).write_bytes(b"edited since")
            raise DestinationUnavailable("connection reset")
        return rewrite(self, path, *args, **options)

    monkeypatch.setattr(RemoteDestination, "rewrite", lost_then_edited)
    monkeypatch.setattr(capture_time.os.path, "lexists", lambda path: False)
    result = correct(db, nas, photos[:1], keep=False)
    assert (result["failed"], result["backup_files"], len(calls)) == (1, True, 2), result


def test_an_upload_the_nas_stops_reading_ends_at_the_deadline(remote, monkeypatch):
    monkeypatch.setenv("FAKE_SSH_MODE", "hang")
    remote.view.idle_timeout = 1
    with pytest.raises(DestinationUnavailable, match="did not answer"):
        remote.rewrite(pieces=[bytes(4_000_000)])


def test_one_unusable_nas_does_not_explain_other_files(nas, monkeypatch, tmp_path):
    monkeypatch.setattr(capture_time_nas, "resolve_ssh_bin", lambda _configured: None)
    assert not nas.files.covers([str(nas.mount / "trip/one.NEF")])
    assert nas.files.problem
    assert not nas.files.covers([str(tmp_path / "elsewhere/a.NEF")])
    assert nas.files.problem is None
    nas.files.sent_whole(["elsewhere/a.NEF"])
    report = nas.files.report()
    assert report["share_files"] == 0
    assert "no ssh program" in report["share_reason"]


def test_no_ssh_program_is_a_reason_not_a_crash(nas, monkeypatch):
    monkeypatch.setattr(capture_time_nas, "resolve_ssh_bin", lambda _configured: None)
    with pytest.raises(RemoteToolError, match="no ssh program"):
        capture_time_nas._reachable(nas.target)
    assert not nas.files.covers([str(nas.mount / "trip/one.NEF")])
    assert "no ssh program" in nas.files.problem
