"""A scan waits for a dropped network share and continues where it stopped."""

import errno
import hashlib
import os
import pathlib
import sys
from pathlib import Path

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from image_loader import ScanCancelled
from PIL import Image
from scanner import ScanControl, ScanOptions, scan, volume_outage
from scanner.volume_outage import NetworkShare, ScanVolumeOffline, ShareProbes, _VolumeOutageWait
from volume_reachability import is_offline_error

SHARE = NetworkShare("/Volumes/Photography", "//me@nas/Photography", "smbfs")


class _Signals:
    def __init__(self, cancel_after=None):
        self.statuses = []
        self.checks = 0
        self.cancel_after = cancel_after

    def check_cancelled(self):
        self.checks += 1
        if self.cancel_after is not None and self.checks > self.cancel_after:
            raise ScanCancelled("scan cancelled")

    def emit_status(self, message, **_kwargs):
        self.statuses.append(message)


class _Clock:
    """Monotonic time that advances only when the code under test sleeps."""

    def __init__(self):
        self.now = 1000.0

    def monotonic(self):
        return self.now

    def sleep(self, seconds):
        self.now += seconds


@pytest.fixture
def clock(monkeypatch):
    import volume_reachability

    # Fake mounts and time can leave the real temp volume cached as offline
    # for the next test, especially when /tmp has its own filesystem.
    monkeypatch.setattr(volume_reachability, "_shared", volume_reachability.VolumeReachability())
    fake = _Clock()
    monkeypatch.setattr(volume_outage.time, "monotonic", fake.monotonic)
    monkeypatch.setattr(volume_outage.time, "sleep", fake.sleep)
    return fake


def _waiter(root, signals=None, *, share=SHARE, max_wait_secs=3600):
    return _VolumeOutageWait(
        Path(root), signals or _Signals(), share=share, max_wait_secs=max_wait_secs,
        probes=_PROBES,
    )


_PROBES = ShareProbes(is_offline_error, lambda _root: True, os.path.isdir)


def _timeout(path):
    return TimeoutError(errno.ETIMEDOUT, "Operation timed out", str(path))


def test_timeout_and_dropped_connection_are_outages(tmp_path):
    waiter = _waiter(tmp_path)
    assert waiter.is_outage(_timeout(tmp_path / "a.xmp"))
    assert waiter.is_outage(OSError(errno.ENOTCONN, "Socket is not connected"))
    assert not waiter.is_outage(PermissionError(errno.EACCES, "denied"))


def test_missing_file_is_an_outage_only_when_the_share_is_gone(tmp_path, monkeypatch):
    missing = FileNotFoundError(errno.ENOENT, "No such file", str(tmp_path / "a.xmp"))
    monkeypatch.setattr(volume_outage.os.path, "ismount", lambda path: True)
    assert not _waiter(tmp_path).is_outage(missing)
    assert _waiter(tmp_path / "unmounted").is_outage(missing)
    # An unmounted share can leave its mount-point folder behind, so a scan
    # rooted there still finds a directory; it is no longer a mount, though.
    monkeypatch.setattr(volume_outage.os.path, "ismount", lambda path: False)
    assert _waiter(tmp_path).is_outage(missing)


def test_an_outage_judged_during_the_walk_stays_an_outage(tmp_path, monkeypatch):
    from scanner.volume_outage import ShareOutage

    monkeypatch.setattr(volume_outage.os.path, "ismount", lambda path: True)
    missing = FileNotFoundError(errno.ENOENT, "No such file", str(tmp_path / "sub"))
    outage = ShareOutage.from_error(missing)
    # The root is back, so the bare error no longer looks like an outage,
    # but the one discovery raised while the root was gone still does.
    assert not _waiter(tmp_path).is_outage(missing)
    assert _waiter(tmp_path).is_outage(outage)
    assert outage.errno == errno.ENOENT
    assert outage.__cause__ is missing


def test_a_root_on_a_local_disk_never_waits(tmp_path):
    waiter = _waiter(tmp_path / "unmounted", share=None)
    assert not waiter.is_outage(_timeout(tmp_path))
    assert not waiter.root_offline()
    with pytest.raises(TimeoutError):
        waiter.call(lambda: (_ for _ in ()).throw(_timeout(tmp_path)), tmp_path / "a.jpg")


def test_zero_wait_turns_off_outage_handling(tmp_path):
    assert not _waiter(tmp_path, max_wait_secs=0).is_outage(_timeout(tmp_path))


def test_call_retries_the_file_once_the_share_answers(tmp_path, monkeypatch, clock):
    answers = iter([False, False, True])
    monkeypatch.setattr(volume_outage, "share_answers", lambda *_a: next(answers))
    monkeypatch.setattr(volume_outage, "share_mounted", lambda share: True)
    attempts = []

    def read():
        attempts.append(clock.now)
        if len(attempts) == 1:
            raise _timeout(tmp_path / "DSC_7388.xmp")
        return "stat"

    signals = _Signals()
    waiter = _waiter(tmp_path, signals)
    assert waiter.call(read, tmp_path / "DSC_7388.NEF") == "stat"
    assert len(attempts) == 2
    assert waiter.outages == 1
    assert clock.now - attempts[0] == 2 * volume_outage.POLL_SECS
    assert signals.statuses[-1] == (
        "Waiting for /Volumes/Photography to reconnect (less than a minute so far). "
        "The scan will continue at DSC_7388.NEF."
    )


def _eio(path):
    return OSError(errno.EIO, "Input/output error", str(path))


def test_a_file_that_keeps_failing_on_an_answering_share_is_not_retried_forever(
    tmp_path, monkeypatch, clock,
):
    monkeypatch.setattr(volume_outage, "share_answers", lambda *_a: True)
    monkeypatch.setattr(volume_outage, "share_mounted", lambda share: True)
    attempts = []

    def read():
        attempts.append(clock.now)
        raise _eio(tmp_path / "a.NEF")

    waiter = _waiter(tmp_path)
    with pytest.raises(OSError) as raised:
        waiter.call(read, tmp_path / "a.NEF")
    assert raised.value.errno == errno.EIO
    assert len(attempts) <= 2
    assert waiter.outages == 0


def test_repeated_outages_of_one_call_share_one_deadline(tmp_path, monkeypatch, clock):
    # Each outage clears after one poll, but the file keeps failing, so the
    # retries together must stop at the limit.
    answers = iter([False, True] * 1000)
    monkeypatch.setattr(volume_outage, "share_answers", lambda *_a: next(answers))
    monkeypatch.setattr(volume_outage, "share_mounted", lambda share: True)
    waiter = _waiter(tmp_path, max_wait_secs=10 * 60)
    with pytest.raises(ScanVolumeOffline):
        waiter.call(lambda: (_ for _ in ()).throw(_timeout(tmp_path)), tmp_path / "a.NEF")
    assert clock.now - 1000.0 <= 10 * 60 + volume_outage.POLL_SECS


def test_a_walk_error_on_an_answering_share_ends_discovery_instead_of_restarting(
    tmp_path, monkeypatch, clock,
):
    from scanner.discovery import _Discovery

    monkeypatch.setattr(volume_outage, "share_answers", lambda *_a: True)
    monkeypatch.setattr(volume_outage, "share_mounted", lambda share: True)
    waiter = _waiter(tmp_path)
    discovery = _Discovery(
        tmp_path, tmp_path, None, signals=_Signals(), restrict_dirs=None,
        restrict_files=None, skip_paths=None, recursive=True,
        permission_error_callback=None, is_outage=waiter.is_outage,
    )
    walks = []

    def walk():
        walks.append(1)
        discovery._on_walk_error(_eio(tmp_path / "sub"))

    with pytest.raises(OSError) as raised:
        waiter.call(walk, tmp_path)
    assert raised.value.errno == errno.EIO
    assert len(walks) <= 2


def test_wait_gives_up_after_the_limit_and_names_the_share_and_file(tmp_path, monkeypatch, clock):
    monkeypatch.setattr(volume_outage, "share_answers", lambda *_a: False)
    monkeypatch.setattr(volume_outage, "share_mounted", lambda share: True)
    waiter = _waiter(tmp_path, max_wait_secs=2 * 60 * 60)
    cause = _timeout(tmp_path / "DSC_7388.xmp")
    with pytest.raises(ScanVolumeOffline) as raised:
        waiter.wait_for_share(tmp_path / "DSC_7388.NEF", cause)
    assert str(raised.value) == (
        "/Volumes/Photography stayed unreachable for 2 h, so the scan stopped at "
        "DSC_7388.NEF. Reconnect the share and scan the folder again; files "
        "already cataloged are kept."
    )
    assert raised.value.__cause__ is cause


def test_an_unmounted_share_is_remounted_with_growing_gaps(tmp_path, monkeypatch, clock):
    remounts = []
    monkeypatch.setattr(volume_outage, "share_mounted", lambda share: False)
    monkeypatch.setattr(volume_outage, "share_answers", lambda *_a: False)
    monkeypatch.setattr(
        volume_outage, "remount_share", lambda share, timeout: remounts.append(clock.now),
    )
    monkeypatch.setattr(volume_outage, "share_mount_points", lambda share: [])
    signals = _Signals()
    waiter = _waiter(tmp_path, signals, max_wait_secs=10 * 60)
    with pytest.raises(ScanVolumeOffline):
        waiter.wait_for_share(tmp_path / "a.NEF")
    gaps = [later - earlier for earlier, later in zip(remounts, remounts[1:], strict=False)]
    assert gaps == [60.0, 120.0, 240.0]
    assert "Reconnecting /Volumes/Photography..." in signals.statuses


def test_cancel_stops_the_wait(tmp_path, monkeypatch, clock):
    monkeypatch.setattr(volume_outage, "share_answers", lambda *_a: False)
    monkeypatch.setattr(volume_outage, "share_mounted", lambda share: True)
    waiter = _waiter(tmp_path, _Signals(cancel_after=5))
    with pytest.raises(ScanCancelled):
        waiter.wait_for_share(tmp_path / "a.NEF")
    assert clock.now - 1000.0 < volume_outage.POLL_SECS


def test_remount_url_comes_from_the_smb_mount_source():
    assert SHARE.remount_url() == "smb://me@nas/Photography"
    assert NetworkShare("/Volumes/x", "nas:/export", "nfs").remount_url() is None
    assert NetworkShare("/Volumes/x", '//me@nas/a"b', "smbfs").remount_url() is None


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX mount points; only macOS mount tables are read")
def test_find_network_share_picks_the_deepest_network_mount(monkeypatch):
    monkeypatch.setattr(volume_outage, "read_mount_table", lambda: [
        {"source": "/dev/disk3s1", "mount_point": "/", "fs_type": "apfs"},
        {"source": "/dev/disk5s1", "mount_point": "/Volumes/Card", "fs_type": "exfat"},
        {"source": "//me@nas/Photography", "mount_point": "/Volumes/Photography", "fs_type": "smbfs"},
        {"source": "//me@nas/Other", "mount_point": "/Volumes/Photo", "fs_type": "smbfs"},
    ])
    assert volume_outage.find_network_share(Path("/Volumes/Photography/Raw/2026")) == SHARE
    assert volume_outage.find_network_share(Path("/Volumes/Card/DCIM")) is None
    assert volume_outage.find_network_share(Path("/Users/me/Pictures")) is None


def test_share_mounted_requires_the_same_source(monkeypatch):
    rows = [{"source": "//me@nas/Other", "mount_point": "/Volumes/Photography", "fs_type": "smbfs"}]
    monkeypatch.setattr(volume_outage, "read_mount_table", lambda: rows)
    assert not volume_outage.share_mounted(SHARE)
    rows[0]["source"] = SHARE.source
    assert volume_outage.share_mounted(SHARE)


def test_discovery_stops_on_an_outage_instead_of_keeping_a_partial_list(tmp_path):
    from scanner.discovery import _Discovery

    def discovery(is_outage):
        return _Discovery(
            tmp_path, tmp_path, None, signals=_Signals(), restrict_dirs=None,
            restrict_files=None, skip_paths=None, recursive=True,
            permission_error_callback=None, is_outage=is_outage,
        )

    error = _timeout(tmp_path / "sub")
    with pytest.raises(volume_outage.ShareOutage) as raised:
        discovery(lambda exc: True)._on_walk_error(error)
    assert raised.value.errno == errno.ETIMEDOUT
    discovery(lambda exc: False)._on_walk_error(error)
    discovery(None)._on_walk_error(error)


# -- whole scans -----------------------------------------------------------


def _make_photos(root, names):
    root.mkdir(parents=True, exist_ok=True)
    for name in names:
        Image.new("RGB", (200, 100), color="green").save(root / name)


@pytest.fixture
def on_share(monkeypatch, clock):
    """Treat the scan root as a network share that answers when asked."""
    import scanner.scan_run as scan_run

    checks = []
    monkeypatch.setattr(scan_run, "find_network_share", lambda root: SHARE)
    monkeypatch.setattr(volume_outage, "share_mounted", lambda share: True)
    # The fake share's mount point does not exist here; treat it as mounted.
    monkeypatch.setattr(volume_outage.os.path, "ismount", lambda path: path == SHARE.mount_point)
    monkeypatch.setattr(
        volume_outage, "share_answers", lambda share, root, _probes: checks.append(root) or True,
    )
    return checks


def test_scan_waits_out_a_sidecar_timeout_and_catalogs_every_file(tmp_path, monkeypatch, on_share):
    import scanner.scan_run as scan_run
    from db import Database

    root = tmp_path / "photos"
    _make_photos(root, ["a.jpg", "b.jpg", "c.jpg"])
    # ExifTool answers for every file, so the only share check is the one
    # the sidecar timeout causes (without ExifTool every file looks missing
    # from the metadata batch, which triggers its own outage check).
    monkeypatch.setattr(
        scan_run, "extract_metadata", lambda paths, **_kwargs: {p: {"File": {}} for p in paths},
    )
    real_stat = pathlib.Path.stat
    timed_out = []

    def flaky_stat(self, *args, **kwargs):
        if self.name == "b.xmp" and not timed_out:
            timed_out.append(self)
            raise _timeout(self)
        return real_stat(self, *args, **kwargs)

    monkeypatch.setattr(pathlib.Path, "stat", flaky_stat)
    db = Database(str(tmp_path / "test.db"))
    counts = scan(str(root), db)
    assert timed_out == [root / "b.xmp"]
    assert on_share == [root]
    assert counts["indexed"] == 3
    files = {row["filename"] for row in db.conn.execute("SELECT filename FROM photos")}
    assert files == {"a.jpg", "b.jpg", "c.jpg"}


def test_scan_rehashes_a_file_the_outage_hid_from_the_hasher(tmp_path, monkeypatch, on_share):
    import scanner.features as features
    import scanner.scan_run as scan_run
    from db import Database

    root = tmp_path / "photos"
    _make_photos(root, ["a.jpg", "b.jpg"])
    # ExifTool answers for every file, so the only gap the outage leaves
    # is b.jpg's hash (without ExifTool the metadata re-read would take
    # the single offline answer meant for the hasher).
    monkeypatch.setattr(
        scan_run, "extract_metadata", lambda paths, **_kwargs: {p: {"File": {}} for p in paths},
    )
    real_features = features._compute_file_features
    hidden = []

    def flaky_features(path, verified=None):
        if path.endswith("b.jpg") and not hidden:
            hidden.append(path)
            return None, None
        return real_features(path, verified)

    monkeypatch.setattr(features, "_compute_file_features", flaky_features)
    _share_answers_after_one_miss(monkeypatch, on_share)
    db = Database(str(tmp_path / "test.db"))
    scan(str(root), db)
    stored = db.conn.execute(
        "SELECT file_hash FROM photos WHERE filename = 'b.jpg'",
    ).fetchone()["file_hash"]
    assert stored == hashlib.sha256((root / "b.jpg").read_bytes()).hexdigest()
    # One check finds the share hung, the next finds it back.
    assert on_share == [root, root]


def test_the_scan_waits_for_the_share_with_the_hashing_lease_released(
    tmp_path, monkeypatch, on_share,
):
    import contextlib

    import scanner.features as features
    import scanner.scan_run as scan_run
    from db import Database

    root = tmp_path / "photos"
    _make_photos(root, ["a.jpg", "b.jpg"])
    monkeypatch.setattr(
        scan_run, "extract_metadata", lambda paths, **_kwargs: {p: {"File": {}} for p in paths},
    )
    real_features = features._compute_file_features
    hidden = []

    def flaky_features(path, verified=None):
        if path.endswith("b.jpg") and not hidden:
            hidden.append(path)
            return None, None
        return real_features(path, verified)

    monkeypatch.setattr(features, "_compute_file_features", flaky_features)
    lease = {"held": False}
    real_claim = features._claim_worker_count

    @contextlib.contextmanager
    def tracked_claim(*args, **kwargs):
        with real_claim(*args, **kwargs) as workers:
            lease["held"] = True
            try:
                yield workers
            finally:
                lease["held"] = False

    monkeypatch.setattr(features, "_claim_worker_count", tracked_claim)
    # Hung for the hasher's check and the wait's first poll, then back.
    answers = iter([False, False])
    outage = {"active": False}

    def share_answers(share, root_path, _probes):
        on_share.append(root_path)
        answered = next(answers, True)
        outage["active"] = not answered
        return answered

    monkeypatch.setattr(volume_outage, "share_answers", share_answers)
    checked_during_outage = []

    def cancel_check():
        # The caller's parking probe; a pause would park here.
        if outage["active"]:
            checked_during_outage.append(lease["held"])
        return False

    db = Database(str(tmp_path / "test.db"))
    scan(str(root), db, control=ScanControl(cancel_check=cancel_check, cancel_only_check=lambda: False))
    assert checked_during_outage
    assert not any(checked_during_outage)
    stored = db.conn.execute(
        "SELECT file_hash FROM photos WHERE filename = 'b.jpg'",
    ).fetchone()["file_hash"]
    assert stored == hashlib.sha256((root / "b.jpg").read_bytes()).hexdigest()


def test_every_hash_that_failed_during_one_outage_is_retried(tmp_path, monkeypatch, on_share):
    import scanner.features as features
    import scanner.scan_run as scan_run
    from db import Database
    from scanner.hashing import _compute_file_features

    root = tmp_path / "photos"
    names = ["a.jpg", "b.jpg", "c.jpg", "d.jpg"]
    _make_photos(root, names)
    monkeypatch.setattr(
        scan_run, "extract_metadata", lambda paths, **_kwargs: {p: {"File": {}} for p in paths},
    )
    passes = []

    def iter_features(self, files, paths):
        # The first pass stands for a pool whose workers all hit the drop:
        # b, c and d were already queued as failures before the scan saw b.
        first = not passes
        passes.append([path.name for path in files])
        for path, path_str in zip(files, paths, strict=True):
            if first and path.name != "a.jpg":
                yield path, (None, None)
            else:
                yield path, _compute_file_features(path_str, None)

    monkeypatch.setattr(features._FeatureHasher, "iter_features", iter_features)
    _share_answers_after_one_miss(monkeypatch, on_share)
    db = Database(str(tmp_path / "test.db"))
    scan(str(root), db)
    assert passes == [names, ["b.jpg", "c.jpg", "d.jpg"]]
    stored = {
        row["filename"]: row["file_hash"]
        for row in db.conn.execute("SELECT filename, file_hash FROM photos")
    }
    assert stored == {
        name: hashlib.sha256((root / name).read_bytes()).hexdigest() for name in names
    }


def test_inside_the_lease_a_lost_share_raises_instead_of_waiting(tmp_path, monkeypatch, clock):
    from scanner.volume_outage import ShareLostInsideLease

    monkeypatch.setattr(volume_outage, "share_answers", lambda *_a: False)
    monkeypatch.setattr(volume_outage, "share_mounted", lambda share: True)
    signals = _Signals()
    waiter = _waiter(tmp_path, signals)
    cause = _timeout(tmp_path / "a.xmp")
    with waiter.inside_lease(), pytest.raises(ShareLostInsideLease) as raised:
        waiter.call(lambda: (_ for _ in ()).throw(cause), tmp_path / "a.NEF")
    assert raised.value.path == tmp_path / "a.NEF"
    assert raised.value.cause is cause
    assert clock.now == 1000.0
    assert signals.checks == 0


def test_the_wait_never_runs_past_its_deadline(tmp_path, monkeypatch, clock):
    answers = iter([False, True])
    monkeypatch.setattr(volume_outage, "share_answers", lambda *_a: next(answers))
    monkeypatch.setattr(volume_outage, "share_mounted", lambda share: True)
    waiter = _waiter(tmp_path, max_wait_secs=1)
    with pytest.raises(ScanVolumeOffline):
        waiter.wait_for_share(tmp_path / "a.NEF")
    assert clock.now - 1000.0 == 1


def test_a_wait_that_starts_after_the_deadline_fails_at_once(tmp_path, monkeypatch, clock):
    monkeypatch.setattr(volume_outage, "share_answers", lambda *_a: True)
    waiter = _waiter(tmp_path, max_wait_secs=60)
    with pytest.raises(ScanVolumeOffline):
        waiter.wait_for_share(tmp_path / "a.NEF", started=clock.now - 60)


def test_a_share_that_came_back_somewhere_else_fails_the_wait_at_once(tmp_path, monkeypatch, clock):
    monkeypatch.setattr(volume_outage, "share_answers", lambda *_a: False)
    monkeypatch.setattr(volume_outage, "share_mounted", lambda share: False)
    monkeypatch.setattr(
        volume_outage, "share_mount_points", lambda share: ["/Volumes/Photography-1"],
    )
    monkeypatch.setattr(volume_outage, "remount_share", lambda share, timeout: pytest.fail("remounted"))
    waiter = _waiter(tmp_path)
    with pytest.raises(ScanVolumeOffline, match="came back at /Volumes/Photography-1"):
        waiter.wait_for_share(tmp_path / "a.NEF")
    assert clock.now == 1000.0


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX mount points; only macOS mount tables are read")
def test_share_answers_reads_the_mount_table_after_the_file_checks(tmp_path, monkeypatch):
    calls = []
    rows = [{"source": SHARE.source, "mount_point": SHARE.mount_point, "fs_type": "smbfs"}]

    def probe(path):
        calls.append(("probe", path))
        # Another share takes the mount point while the checks run.
        rows[0]["source"] = "//me@nas/Other"
        return True

    def is_dir(path):
        calls.append(("is_dir", path))
        return True

    monkeypatch.setattr(volume_outage, "read_mount_table", lambda: calls.append(("mounts",)) or rows)
    probes = ShareProbes(is_offline_error, probe, is_dir)
    root = Path(SHARE.mount_point) / "Raw"
    assert not volume_outage.share_answers(SHARE, root, probes)
    assert calls == [("probe", SHARE.mount_point), ("is_dir", str(root)), ("mounts",)]


def test_a_sidecar_wait_makes_triage_read_the_image_again(tmp_path):
    from types import SimpleNamespace

    from scanner.triage import _IncrementalTriage

    image, xmp = tmp_path / "a.NEF", tmp_path / "a.xmp"
    outage = SimpleNamespace(outages=0)
    reads = []

    def stat(path, _image_path):
        reads.append(path.name)
        if path == xmp:
            if outage.outages == 0:
                outage.outages += 1  # the sidecar stat waited out an outage
            raise FileNotFoundError(errno.ENOENT, "No such file", str(path))
        if len(reads) > 1:
            # The image was deleted while the share was away.
            raise FileNotFoundError(errno.ENOENT, "No such file", str(path))
        return os.stat(tmp_path)

    triage = SimpleNamespace(outage=outage, _stat=stat)
    assert _IncrementalTriage._stat_with_sidecar(triage, image, xmp) is None
    assert reads == ["a.NEF", "a.xmp", "a.NEF"]


def test_discovery_keeps_a_one_shot_file_filter_for_a_second_walk(tmp_path):
    from scanner.discovery import _Discovery

    discovery = _Discovery(
        tmp_path, tmp_path, None, signals=_Signals(), restrict_dirs=None,
        restrict_files=(str(tmp_path / name) for name in ["a.jpg"]), skip_paths=None,
        recursive=True, permission_error_callback=None,
    )
    assert discovery.restrict_files == (str(tmp_path / "a.jpg"),)


def _share_answers_after_one_miss(monkeypatch, checks):
    """The share is hung for one check, then answers; ``isdir`` stays True
    throughout, as it does from cached attributes on a hung SMB mount."""
    answers = iter([False])
    monkeypatch.setattr(
        volume_outage, "share_answers",
        lambda share, root, _probes: checks.append(root) or next(answers, True),
    )


def test_scan_rereads_metadata_exiftool_missed_during_an_outage(tmp_path, monkeypatch, on_share):
    import scanner.scan_run as scan_run
    from db import Database

    root = tmp_path / "photos"
    _make_photos(root, ["a.jpg", "b.jpg"])
    calls = []

    def extract(paths, **_kwargs):
        calls.append(sorted(Path(p).name for p in paths))
        if len(calls) == 1:
            return {str(root / "a.jpg"): {"File": {}}}
        return {p: {"File": {}} for p in paths}

    monkeypatch.setattr(scan_run, "extract_metadata", extract)
    _share_answers_after_one_miss(monkeypatch, on_share)
    scan(str(root), Database(str(tmp_path / "test.db")))
    assert calls == [["a.jpg", "b.jpg"], ["b.jpg"]]
    assert on_share == [root, root]


def test_scan_fails_with_the_share_named_when_it_never_returns(tmp_path, monkeypatch, clock):
    import scanner.scan_run as scan_run
    from db import Database

    root = tmp_path / "photos"
    _make_photos(root, ["a.jpg"])
    monkeypatch.setattr(scan_run, "find_network_share", lambda root: SHARE)
    monkeypatch.setattr(volume_outage, "share_mounted", lambda share: True)
    # The fake share's mount point does not exist here; treat it as mounted.
    monkeypatch.setattr(volume_outage.os.path, "ismount", lambda path: path == SHARE.mount_point)
    monkeypatch.setattr(volume_outage, "share_answers", lambda *_a: False)
    real_stat = pathlib.Path.stat
    monkeypatch.setattr(
        pathlib.Path, "stat",
        lambda self, *a, **k: (
            (_ for _ in ()).throw(_timeout(self)) if self.name == "a.xmp" else real_stat(self, *a, **k)
        ),
    )
    with pytest.raises(ScanVolumeOffline, match="stopped at a.jpg"):
        scan(
            str(root), Database(str(tmp_path / "test.db")),
            options=ScanOptions(volume_outage_wait_secs=600),
        )


def test_metadata_recovery_keeps_one_deadline_and_flags_the_folder_partial(
    tmp_path, monkeypatch, clock,
):
    import scanner.scan_run as scan_run
    from db import Database

    root = tmp_path / "photos"
    _make_photos(root, ["a.jpg", "b.jpg"])
    monkeypatch.setattr(scan_run, "find_network_share", lambda root: SHARE)
    monkeypatch.setattr(volume_outage, "share_mounted", lambda share: True)
    # The fake share's mount point does not exist here; treat it as mounted.
    monkeypatch.setattr(volume_outage.os.path, "ismount", lambda path: path == SHARE.mount_point)
    # The share drops for every check and is back by the wait's first
    # poll, so no single wait ever runs long; only a shared deadline ends it.
    answers = iter([False, True] * 1000)
    monkeypatch.setattr(volume_outage, "share_answers", lambda *_a: next(answers))

    def extract(paths, **_kwargs):
        clock.now += 60  # each ExifTool pass takes a minute
        return {p: {"File": {}} for p in paths if not p.endswith("b.jpg")}

    monkeypatch.setattr(scan_run, "extract_metadata", extract)
    db = Database(str(tmp_path / "test.db"))
    with pytest.raises(ScanVolumeOffline):
        scan(str(root), db, options=ScanOptions(volume_outage_wait_secs=600))
    assert clock.now - 1000.0 <= 600 + 2 * 60
    statuses = {row["status"] for row in db.conn.execute("SELECT status FROM folders")}
    assert statuses == {"partial"}


def test_scan_options_default_to_six_hours():
    assert ScanOptions().volume_outage_wait_secs == volume_outage.DEFAULT_WAIT_SECS
