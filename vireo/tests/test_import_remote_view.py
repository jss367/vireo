"""Tests for ``import_job.remote_view``: the NAS seen only through SSH.

The fake ``ssh`` drops its options and the target and runs the remote
command with ``sh -c``, so ``RemoteDestination`` runs its real NAS
program against a local directory standing in for the NAS.
"""

import hashlib
import os
import sys
import time

import pytest
from fake_nas import write_fake_ssh
from import_job.copy_verify import DestReadCancelled
from import_job.remote_view import (
    STAGE_MARKER,
    STAGE_MARKER_MAGIC,
    DestinationUnavailable,
    RemoteDestination,
    RemoteToolError,
    classify_ssh_failure,
    smb_mtime,
)

pytestmark = pytest.mark.skipif(sys.platform == "win32", reason="the fake NAS needs a POSIX shell")



@pytest.fixture
def nas(tmp_path):
    ssh = write_fake_ssh(tmp_path)
    root = tmp_path / "nas"
    root.mkdir()
    view = RemoteDestination(
        {"host": "nas", "user": "me", "ssh_bin": ssh},
        remote_root=str(root), mount_root=str(tmp_path / "mount"), time_unit_ns=1,
        idle_timeout=20,
    )
    return view, root


def test_list_dir_keeps_awkward_names_and_reports_types(nas):
    view, root = nas
    folder = root / "day"
    folder.mkdir()
    names = ["-dash.NEF", "tab\there.NEF", "new\nline.NEF", "café.NEF"]
    for n in names:
        (folder / n).write_bytes(b"x" * 3)
    (folder / "sub").mkdir()
    os.symlink("sub", folder / "link")
    os.symlink("nowhere", folder / "dangling")

    listing = view.list_dir(str(folder))

    assert set(listing) == {*names, "sub", "link", "dangling"}
    assert {listing[n].type for n in names} == {"f"}
    assert listing["sub"].type == "d"
    assert listing["link"].type == "l"
    assert listing["dangling"].type == "l"
    assert listing[names[0]].size == 3
    assert listing[names[0]].mtime_ns == os.lstat(folder / names[0]).st_mtime_ns


def test_list_dir_of_missing_folder_is_none(nas):
    view, root = nas
    assert view.list_dir(str(root / "absent")) is None


def test_hash_files_answers_every_path(nas):
    view, root = nas
    (root / "a.NEF").write_bytes(b"abc")
    (root / "d").mkdir()
    paths = [str(root / "a.NEF"), str(root / "gone.NEF"), str(root / "d")]

    hashes = view.hash_files(paths)

    assert hashes[paths[0]].sha256 == hashlib.sha256(b"abc").hexdigest()
    assert hashes[paths[0]].size == 3
    assert hashes[paths[1]].missing and hashes[paths[1]].sha256 is None
    assert hashes[paths[2]].sha256 is None and "not a regular file" in hashes[paths[2]].error


def test_publish_never_replaces_an_existing_name(nas):
    view, root = nas
    stage = view.open_stage(str(root), "tok")
    for n in ("file", "dir", "link", "new"):
        with open(os.path.join(stage, n), "wb") as f:
            f.write(b"staged-" + n.encode())
    (root / "file").write_bytes(b"user's own file")
    (root / "dir").mkdir()
    os.symlink("dir", root / "link")

    results = view.publish([(os.path.join(stage, n), str(root / n)) for n in ("file", "dir", "link", "new")])

    assert {n: results[str(root / n)].result for n in ("file", "dir", "link", "new")} == {
        "file": "exists", "dir": "exists", "link": "exists", "new": "published"}
    assert (root / "file").read_bytes() == b"user's own file"
    assert os.listdir(root / "dir") == []
    assert (root / "new").read_bytes() == b"staged-new"
    # Refused files stay staged for the caller to reconcile; the published one left.
    assert sorted(os.listdir(stage)) == sorted([STAGE_MARKER, "file", "dir", "link"])


def test_stage_is_reused_only_with_its_own_marker(nas):
    view, root = nas
    first = view.open_stage(str(root), "tok")
    assert view.open_stage(str(root), "tok") == first
    marker = os.path.join(first, STAGE_MARKER)
    assert open(marker).read() == STAGE_MARKER_MAGIC + "tok\n"
    # A user folder with the reserved name but no marker is not ours.
    (root / ".vireo-import-user").mkdir()
    assert view.open_stage(str(root), "user") is None
    # A symlink at the stage name is not ours either, even to a marked folder.
    os.symlink(first, root / ".vireo-import-alias")
    assert view.open_stage(str(root), "alias") is None


def test_close_stage_removes_only_an_empty_stage(nas):
    view, root = nas
    stage = view.open_stage(str(root), "tok")
    with open(os.path.join(stage, "left.NEF"), "wb") as f:
        f.write(b"x")
    assert view.close_stage(stage) == ["left.NEF"]
    assert os.path.isdir(stage)
    os.unlink(os.path.join(stage, "left.NEF"))
    assert view.close_stage(stage) == []
    assert not os.path.exists(stage)


def test_self_test_passes_and_cleans_up(nas):
    view, root = nas
    view.self_test()
    assert os.listdir(root) == []


def test_connection_failure_is_temporary(nas, monkeypatch):
    view, root = nas
    monkeypatch.setenv("FAKE_SSH_MODE", "down")
    with pytest.raises(DestinationUnavailable):
        view.list_dir(str(root))


def test_refused_login_is_not_temporary(nas, monkeypatch):
    view, root = nas
    monkeypatch.setenv("FAKE_SSH_MODE", "denied")
    with pytest.raises(RemoteToolError):
        view.list_dir(str(root))


def test_cut_off_answer_is_never_read_as_absent(nas, monkeypatch):
    view, root = nas
    (root / "a.NEF").write_bytes(b"abc")
    monkeypatch.setenv("FAKE_SSH_MODE", "truncate")
    with pytest.raises(DestinationUnavailable):
        view.list_dir(str(root))
    with pytest.raises(DestinationUnavailable):
        view.hash_files([str(root / "a.NEF")])


def test_pipes_are_read_without_selectors(nas, monkeypatch):
    # On Windows ``select()`` rejects subprocess pipes (WinError 10038).
    import selectors

    class SocketsOnly:
        def __init__(self, *a, **k):
            pass

        def register(self, *a, **k):
            raise OSError(10038, "An operation was attempted on something that is not a socket")

    monkeypatch.setattr(selectors, "DefaultSelector", SocketsOnly)
    view, root = nas
    (root / "a.NEF").write_bytes(b"abc")
    assert set(view.list_dir(str(root))) == {"a.NEF"}
    view.self_test()


def test_silent_nas_times_out_and_is_killed(nas, monkeypatch):
    view, root = nas
    view.idle_timeout = 1
    monkeypatch.setenv("FAKE_SSH_MODE", "hang")
    start = time.monotonic()
    with pytest.raises(DestinationUnavailable, match="did not answer"):
        view.list_dir(str(root))
    assert time.monotonic() - start < 30


def test_stop_ends_a_waiting_call(nas, monkeypatch):
    view, root = nas
    monkeypatch.setenv("FAKE_SSH_MODE", "hang")
    start = time.monotonic()
    with pytest.raises(DestReadCancelled):
        view._call("list", [str(root)], stop_requested=lambda: time.monotonic() - start > 0.5)
    assert time.monotonic() - start < 30


def test_catalog_and_nas_paths_map_through_the_configured_roots(nas, tmp_path):
    view, root = nas
    mount = tmp_path / "mount"
    cat = os.path.join(mount, "Raw Files", "Brazil", "DSC 1.NEF")
    assert view.nas_path(cat) == f"{root}/Raw Files/Brazil/DSC 1.NEF"
    assert view.catalog_path(f"{root}/Raw Files/Brazil/DSC 1.NEF") == cat
    assert view.covers(cat)
    assert not view.covers(str(tmp_path / "mountain" / "x.NEF"))
    with pytest.raises(ValueError):
        view.nas_path(str(tmp_path / "elsewhere" / "x.NEF"))


def test_smb_mtime_truncates_to_the_share_time_unit():
    ns = 1_796_746_460_792_081_026
    assert smb_mtime(ns) == 1_796_746_460 + 792_081_000 * 1e-9
    assert smb_mtime(ns, 1) == 1_796_746_460 + 792_081_026 * 1e-9
    # A camera card's whole-second time is unchanged.
    assert smb_mtime(1_796_746_460_000_000_000) == 1_796_746_460.0


@pytest.mark.parametrize(("rc", "stderr", "expected"), [
    (255, "ssh: connect to host nas: Connection refused", DestinationUnavailable),
    (255, "Host key verification failed.", RemoteToolError),
    (127, "sh: python3: not found", RemoteToolError),
    (1, "Traceback ...", RemoteToolError),
])
def test_classify_ssh_failure(rc, stderr, expected):
    assert classify_ssh_failure(rc, stderr) is expected
