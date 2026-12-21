"""The two inventory checks can use a saved remote without a local mount."""

import os
import shlex
import subprocess
import sys

import config
import nas_inventory as nas
import new_images
import pytest
from dir_listing_cache import DirListingCache, ListingPass
from job_summaries import describe_result
from services import missing_originals, photo_ingest, workspace_folders
from wait import wait_for_job_via_client


@pytest.fixture
def target(tmp_path, monkeypatch):
    mount = tmp_path / "absent share"
    target = dict(id="test", name="Archive", host="nas.example", user="test", port=2222,
                  remote_path="/volume/photo archive", mount_path=str(mount), ssh_key="key file")
    monkeypatch.setattr(config, "get_remote_targets", lambda: [target])
    monkeypatch.setattr(nas, "_retry_at", {})
    monkeypatch.setattr(nas, "resolve_ssh_bin", lambda path: "test-ssh")
    return target


def _photo(db, path, filename, *, offline=False):
    fid = workspace_folders.add_folder(db, str(path))
    photo_ingest.add_photo(db, folder_id=fid, filename=filename,
                           extension=".nef", file_size=42, file_mtime=1.0)
    if offline:
        db.conn.execute("UPDATE folders SET status='missing' WHERE id=?", (fid,))
    db.commit()
    return fid


@pytest.mark.skipif(os.name == "nt", reason="Runs the NAS's POSIX program locally")
def test_unmounted_discovery_and_missing_checks_use_one_connection_each(db, tmp_path, target, monkeypatch):
    from pathlib import Path

    ws = db.ensure_default_workspace()
    db.set_active_workspace(ws)
    mount = Path(target["mount_path"])
    remote = tmp_path.resolve() / "remote's archive"
    target["remote_path"] = str(remote)
    sub = remote / "shoot" / "nested"
    sub.mkdir(parents=True)
    (sub / "bird's\nphoto.NEF").touch()
    (remote / "shoot" / "known.NEF").touch()
    (remote / "shoot" / ".hidden.NEF").touch()
    (remote / "shoot" / "link").symlink_to(sub)
    for name in ("library.photoslibrary", "@eaDir", ".vireo-import-batch"):
        directory = remote / "shoot" / name
        directory.mkdir()
        (directory / "skip.jpg").touch()
    (remote / "shoot" / ".vireo-import-batch" / ".vireo-stage").write_text(nas.IMPORT_STAGE_MAGIC)
    (remote / "other").mkdir()
    (remote / "other" / "gone.NEF.XMP").touch()
    _photo(db, mount / "shoot", "known.NEF", offline=True)
    _photo(db, mount / "other", "gone.NEF")
    assert not mount.exists()
    calls = []
    run = subprocess.run

    def run_local(argv, **kwargs):
        if argv[0] != "test-ssh":
            return run(argv, **kwargs)
        calls.append(argv)
        assert "BatchMode=yes" in argv and "StrictHostKeyChecking=yes" in argv
        assert argv[-2] == "test@nas.example" and "2222" in argv and "key file" in argv
        assert str(remote) not in argv[-1]
        command = shlex.split(argv[-1])
        assert command[:2] == ["python3", "-c"]
        return run([sys.executable, *command[1:]], **kwargs)

    monkeypatch.setattr(nas.subprocess, "run", run_local)
    result = new_images.count_new_images_for_workspace(db, ws)
    assert result["ssh_folders"] == 3
    assert result["sample"] == [str(mount / "shoot" / "nested" / "bird's\nphoto.NEF")]
    assert not result["unreachable_roots"]
    scan = ListingPass(DirListingCache())
    missing = missing_originals.get_missing_photos(db, listing_pass=scan)
    assert [row["filename"] for row in missing] == ["gone.NEF"]
    assert missing_originals._has_sidecar(str(mount / "other" / "gone.NEF"), scan)
    assert (scan.read, scan.unchecked) == (2, [])
    assert len(calls) == 2


@pytest.mark.skipif(os.name == "nt", reason="Runs the NAS's POSIX program locally")
def test_recursive_inventory_builds_paths_without_per_file_relpath(tmp_path, target, monkeypatch):
    import io
    from unittest.mock import patch

    root = tmp_path.resolve() / "photos"
    expected = set()
    for folder in (root, root / "a" / "nested", root / "b" / "nested"):
        folder.mkdir(parents=True)
        for i in range(10):
            photo = folder / f"photo {i}.jpg"
            photo.touch()
            expected.add(str(photo.relative_to(root)))

    def run_local(argv, **kwargs):
        # Count expensive calls instead of comparing wall times on CI.
        with (
            patch("sys.stdin", io.StringIO(kwargs["input"].decode())),
            patch("sys.stdout", new_callable=io.StringIO) as output,
            patch("os.path.relpath", wraps=os.path.relpath) as relpath,
        ):
            exec(shlex.split(argv[-1])[-1], {})
        assert relpath.call_count <= 5  # five directories, thirty files
        return subprocess.CompletedProcess(argv, 0, output.getvalue().encode())

    monkeypatch.setattr(nas.subprocess, "run", run_local)
    listing = nas._read(target, {"local": str(root)}, True, [])["local"]
    assert listing.folders == 5
    assert set(listing.files) == expected


def test_large_recursive_inventory_has_time_to_finish_without_extending_connect(target, monkeypatch):
    path = target["mount_path"]

    def ssh(argv, **kwargs):
        assert "ConnectTimeout=5" in argv
        # A large NAS walk can take 23 seconds including connection setup.
        if kwargs["timeout"] < 23:
            raise subprocess.TimeoutExpired(argv, kwargs["timeout"])
        assert kwargs["timeout"] <= 60
        return subprocess.CompletedProcess(argv, 0, b'[2, ["shoot/a.jpg"]]\n{"end":true}\n')

    monkeypatch.setattr(nas.subprocess, "run", ssh)
    result = nas.Inventory().read([path], recursive=True, manual=False, checkpoint=lambda: None)
    assert result[path] == nas.Listing(2, [os.path.join("shoot", "a.jpg")])


def test_timeout_backs_off_across_checks_and_manual_retry_recovers(db, tmp_path, target, monkeypatch, caplog):
    ws = db.ensure_default_workspace()
    db.set_active_workspace(ws)
    path = target["mount_path"]
    _photo(db, path, "known.NEF", offline=True)
    local = tmp_path / "local"
    local.mkdir()
    _photo(db, local, "deleted.NEF")
    (local / "new.jpg").touch()
    calls = []

    def read(target, roots, recursive, exclude):
        calls.append(roots)
        if len(calls) == 1:
            raise subprocess.TimeoutExpired(["ssh", nas._PROGRAM], 60)
        return {path: nas.Listing(1, ["known.NEF", "new.NEF"])}

    monkeypatch.setattr(nas, "_read", read)
    first = new_images.count_new_images_for_workspace(db, ws)
    assert first["unreachable_roots"] == first["ssh_unchecked"] == [path]
    assert first["ssh_timed_out"] == [path]
    assert "timed out after 60 seconds" in caplog.text
    assert "def inventory" not in caplog.text
    assert first["sample"] == [str(local / "new.jpg")]
    scan = ListingPass(DirListingCache())
    missing = missing_originals.get_missing_photos(db, listing_pass=scan)
    assert [row["filename"] for row in missing] == ["deleted.NEF"]
    assert scan.unchecked == [path] and len(calls) == 1
    recovered = new_images.count_new_images_for_workspace(db, ws, manual=True)
    assert not recovered["unreachable_roots"]
    assert not recovered["ssh_timed_out"]
    assert recovered["new_count"] == 2 and len(calls) == 2
    assert not nas._retry_at


@pytest.mark.parametrize("output", [
    b'[1, []]\n', b'{"end":true}\n', b'bad JSON\n{"end":true}\n',
    b'[1, ["../escape"]]\n{"end":true}\n', b'[1, ["/outside"]]\n{"end":true}\n',
])
def test_untrusted_or_short_response_never_proves_absence(target, monkeypatch, output):
    path = target["mount_path"]
    monkeypatch.setattr(nas.subprocess, "run", lambda *a, **k: subprocess.CompletedProcess([], 0, output))
    assert nas.Inventory().read([path], recursive=True, manual=False, checkpoint=lambda: None) == {path: None}


def test_scope_and_partial_job_report(app_and_db, target, monkeypatch):
    app, db = app_and_db
    client = app.test_client()
    root = target["mount_path"]
    fid = _photo(db, root, "gone.NEF", offline=True)
    sub = os.path.join(root, "sub")
    _photo(db, sub, "unavailable.NEF")
    outside = root + "-other"
    _photo(db, outside, "outside.NEF")
    calls = []

    def read(target, roots, recursive, exclude):
        calls.append(roots)
        return {root: nas.Listing(1, ["gone.XMP"]), sub: None}

    monkeypatch.setattr(nas, "_read", read)
    response = client.post("/api/photos/missing/check", json={"folder_id": fid}).get_json()
    job = wait_for_job_via_client(client, response["job_id"])
    assert calls == [{root: "/volume/photo archive", sub: "/volume/photo archive/sub"}]
    assert job["status"] == "completed" and not job["result"]["noop"]
    payload = client.get(f"/api/photos/missing?folder_id={fid}").get_json()
    assert payload["unchecked_folders"] == [sub]
    assert payload["ssh_folders"] == 1
    assert [row["filename"] for row in payload["photos"]] == ["gone.NEF"]
    assert payload["photos"][0]["has_xmp_sidecar"]
    summary = describe_result("missing_originals_scan", job["result"])
    assert "1 folder checked over SSH" in summary["summary"]
    assert sub in summary["details"]


def test_offline_job_does_not_give_an_all_clear():
    result = describe_result("missing_originals_scan", dict(
        missing_count=0, unchecked_folders=["/offline"], folders_read=0,
    ))
    assert result["summary"] == "No originals checked · 1 folder unavailable"
    assert result["coverage_incomplete"]
    assert "/offline" in result["details"]


def test_unmapped_siblings_and_ambiguous_targets_do_not_contact_ssh(target, monkeypatch):
    path = target["mount_path"]
    monkeypatch.setattr(config, "get_remote_targets", lambda: [target, dict(target, host="other")])
    monkeypatch.setattr(nas, "_read", lambda *a: pytest.fail("ambiguous target"))
    assert nas.Inventory().read([path, path+"-other"], recursive=False, manual=True,
                                checkpoint=lambda: None) == {path: None}


def test_failed_ssh_with_partial_stdout_is_retried_only_after_backoff(target, monkeypatch):
    from types import SimpleNamespace

    from new_images_cache import NewImagesCache

    clock = [100.]
    monkeypatch.setattr(nas, "time", SimpleNamespace(monotonic=lambda: clock[0]))
    calls = []

    def ssh(argv, **kwargs):
        calls.append(argv)
        return subprocess.CompletedProcess(argv, 255, b'[1, []]\n{"end":true}\n', b"link dropped")

    monkeypatch.setattr(nas.subprocess, "run", ssh)
    path = target["mount_path"]
    inventory = nas.Inventory()

    def check():
        return inventory.read([path], recursive=False, manual=False, checkpoint=lambda: None)

    assert check() == {path: None}
    cache = NewImagesCache()
    monkeypatch.setattr("new_images_cache.time", nas.time)
    partial = {"unreachable_roots": [path], "ssh_unchecked": [path]}
    cache.set("catalog", 1, partial)
    clock[0] += nas.BACKOFF_SECONDS - 1
    assert cache.get("catalog", 1) == partial
    assert check() == {path: None}
    assert len(calls) == 1
    clock[0] += 2
    assert cache.get("catalog", 1) is None
    assert check() == {path: None}
    assert len(calls) == 2


def test_nested_work_local_source_excluded_from_remote_request(db, tmp_path, target, monkeypatch):
    ws = db.ensure_default_workspace()
    db.set_active_workspace(ws)
    root = target["mount_path"]
    source = os.path.join(root, "staged")
    workspace_folders.add_folder(db, root)
    monkeypatch.setattr(new_images, "staged_source_paths", lambda db: [source])
    calls = []

    def read(target, roots, recursive, exclude):
        calls.append(exclude)
        return {root: nas.Listing(1, ["other.jpg"])}

    monkeypatch.setattr(nas, "_read", read)
    result = new_images.count_new_images_for_workspace(db, ws)
    assert calls == [["/volume/photo archive/staged"]]
    assert result["local_copy_excluded"] == result["per_root"][0]["local_copy_excluded"] == [source]
    assert result["ssh_new_count"] == result["new_count"] == 1


def test_nested_work_local_exclusion_keeps_remote_casing_when_keys_fold(db, tmp_path, target, monkeypatch):
    # Windows folds path keys to lower case; the NAS compares exclusions
    # case-sensitively, so the request must carry the real spelling.
    ws = db.ensure_default_workspace()
    db.set_active_workspace(ws)
    root = target["mount_path"]
    source = os.path.join(root, "Staged")
    workspace_folders.add_folder(db, root)
    monkeypatch.setattr(new_images, "staged_source_paths", lambda db: [source])
    monkeypatch.setattr(new_images, "_path_key",
                        lambda path: os.path.normpath(path).lower())
    calls = []

    def read(target, roots, recursive, exclude):
        calls.append(exclude)
        return {root: nas.Listing(1, ["other.jpg"])}

    monkeypatch.setattr(nas, "_read", read)
    result = new_images.count_new_images_for_workspace(db, ws)
    assert calls == [["/volume/photo archive/Staged"]]
    assert result["local_copy_excluded"] == [source]


def test_unreadable_folder_does_not_block_other_folders_on_reachable_nas(target, monkeypatch):
    root = target["mount_path"]
    sibling = os.path.join(root, "sibling")
    calls = []

    def read(target, roots, recursive, exclude):
        calls.append(roots)
        return {p: None if p == root else nas.Listing(1, ["present.NEF"]) for p in roots}

    monkeypatch.setattr(nas, "_read", read)
    inventory = nas.Inventory()
    assert inventory.read([root], recursive=False, manual=False, checkpoint=lambda: None) == {root: None}
    assert inventory.read([sibling], recursive=False, manual=False, checkpoint=lambda: None)[sibling].files
    assert len(calls) == 2


def test_failed_new_images_check_is_visible_in_jobs():
    from web.workspaces import _new_images_walk_job_payload

    payload = _new_images_walk_job_payload(
        {"checked": 0, "found": 0}, {"ssh_unchecked": ["/share"], "unreachable_roots": ["/share"]},
    )
    assert not payload["noop"]
    summary = describe_result("new_images_walk", payload)
    assert "incomplete" in summary["summary"]
    assert "/share" in summary["details"]


def test_job_distinguishes_a_timeout_from_other_unchecked_folders():
    from web.workspaces import _new_images_walk_job_payload

    payload = _new_images_walk_job_payload(
        {"checked": 10, "found": 1},
        {"ssh_unchecked": ["/slow", "/other"], "ssh_timed_out": ["/slow"],
         "unreachable_roots": ["/slow", "/other"]},
    )
    summary = describe_result("new_images_walk", payload)
    assert summary["details"] == ["NAS check timed out:", "/slow", "Unchecked folders:", "/other"]
