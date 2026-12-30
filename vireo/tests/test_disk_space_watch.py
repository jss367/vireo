"""A job warns when its disk runs low, and Process waits for space to return."""

import threading
from collections import namedtuple

import disk_space_watch
import pytest
from disk_space_watch import DiskSpaceWatch
from jobs import JobRunner
from local_processing import GIB
from testing.waits import synchronization_timeout

Usage = namedtuple("Usage", "total used free")


class Disk:
    """One disk behind every path, plus any put at a path in ``others``."""

    def __init__(self):
        self.total, self.free = 1000 * GIB, 500 * GIB
        self.others = {}

    def usage(self, path):
        disk = self.others.get(path, self)
        if disk is None:
            raise OSError("gone")
        return Usage(disk.total, disk.total - disk.free, disk.free)


@pytest.fixture
def disk(monkeypatch):
    disk = Disk()
    monkeypatch.setattr(disk_space_watch.shutil, "disk_usage", disk.usage)
    return disk


class Running:
    """A live job that stops at a checkpoint each time ``step`` is called."""

    def __init__(self, tmp_path, *, job_type="pipeline", pauses=True, paths=()):
        self.runner = JobRunner()
        self.finish = threading.Event()
        self.ready = threading.Event()
        self.job_id = self.runner.start(job_type, self._work)
        assert self.ready.wait(synchronization_timeout(5))
        # Entered without its thread, so each test decides when to look at the disk.
        self.watch = DiskSpaceWatch(self.runner, self.job, [str(tmp_path / "missing"), *paths], pauses=pauses)

    def _work(self, job):
        self.job = job
        self.ready.set()
        while not self.finish.wait(0.01):
            if self.runner.is_cancelled(job["id"]):
                return {}
        return {"ok": True}

    @property
    def status(self):
        return self.runner.get(self.job_id)["status"]

    def progress(self, field):
        return self.runner.get(self.job_id)["progress"].get(field)

    def wait_for(self, *statuses):
        deadline = threading.Event()
        for _ in range(int(synchronization_timeout(5) / 0.01)):
            if self.status in statuses:
                return
            deadline.wait(0.01)
        raise AssertionError(f"job is {self.status}, expected {statuses}")


@pytest.fixture
def start(tmp_path, disk):
    started = []

    def _start(**kwargs):
        started.append(Running(tmp_path, **kwargs))
        return started[-1]

    yield _start
    for running in started:
        running.finish.set()
        running.runner.cancel_job(running.job_id)
        running.wait_for("completed", "cancelled", "failed")
        running.runner.shutdown()


def test_a_full_disk_pauses_the_run_until_space_returns(start, disk):
    run = start()
    disk.free = 1 * GIB
    run.watch.check()
    run.wait_for("paused")
    reason = run.progress("pause_reason")
    assert "1.0 GB free" in reason and "once 4.0 GB is free" in reason
    assert run.progress("space_warning") is None

    disk.free = 3 * GIB
    run.watch.check()
    assert run.status == "paused", "space must recover past the floor before the run continues"
    assert "3.0 GB free" in run.progress("pause_reason")

    disk.free = 11 * GIB
    run.watch.check()
    assert run.status == "running"
    assert run.progress("pause_reason") is None


def test_the_users_resume_wins_until_space_has_recovered(start, disk):
    run = start()
    disk.free = 1 * GIB
    run.watch.check()
    run.wait_for("paused")
    assert run.runner.resume_job(run.job_id)
    for _ in range(2):
        run.watch.check()
        assert run.status == "running"
    assert run.progress("pause_reason") is None
    assert "can fail" in run.progress("space_warning")

    disk.free = 20 * GIB
    run.watch.check()
    disk.free = 1 * GIB
    run.watch.check()
    run.wait_for("paused")


def test_a_pause_the_user_asked_for_is_left_alone(start, disk):
    run = start()
    assert run.runner.pause_job(run.job_id)
    disk.free = 1 * GIB
    run.watch.check()
    run.wait_for("paused")
    assert run.progress("pause_reason") is None
    disk.free = 20 * GIB
    run.watch.check()
    assert run.status == "paused"


def test_cancelling_a_run_paused_for_space_ends_it(start, disk):
    run = start()
    disk.free = 1 * GIB
    run.watch.check()
    run.wait_for("paused")
    run.runner.cancel_job(run.job_id)
    run.wait_for("cancelled")
    run.watch.check()


def test_a_pause_still_pending_when_the_work_ends_does_not_strand_the_job(start, disk):
    run = start()
    disk.free = 1 * GIB
    with run.watch:
        run.wait_for("pausing", "paused")
    assert not run.runner.pause_requested(run.job_id)
    run.watch.check()
    assert run.status == "running"
    assert run.progress("pause_reason") is None


def test_an_outage_during_a_pause_for_space_keeps_the_run_paused(start, disk):
    run = start()
    disk.free = 1 * GIB
    run.watch.check()
    run.wait_for("paused")
    run.runner.push_event(run.job_id, "progress", {"pause_reason": "Paused: source offline"})
    assert not run.runner.pause_job(run.job_id), "the run was already paused"
    for free in (1.5, 20):
        disk.free = free * GIB
        run.watch.check()
        assert run.status == "paused"
        assert run.progress("pause_reason") == "Paused: source offline"
    assert run.runner.resume_job(run.job_id)
    assert run.status == "running"


@pytest.fixture
def small_disk(tmp_path, disk):
    """A second watched folder on its own 20 GB disk, as ``(disk, path)``."""
    folder = tmp_path / "small"
    folder.mkdir()
    small = disk.others[str(folder)] = Disk()
    small.total, small.free = 20 * GIB, GIB // 2
    return small, str(folder)


def test_each_disk_is_judged_by_its_own_size(start, disk, small_disk):
    small, folder = small_disk
    run = start(paths=[folder])
    run.watch.check()
    assert run.status == "running", "0.5 GB is above a 20 GB disk's floor"
    disk.free = 1 * GIB
    run.watch.check()
    run.wait_for("paused")
    assert "1.0 GB free" in run.progress("pause_reason")

    disk.free, small.free = 3 * GIB, 10 * GIB
    run.watch.check()
    assert run.status == "paused", "the large disk has not recovered"
    disk.others[folder] = None
    disk.free = 20 * GIB
    run.watch.check()
    assert run.status == "paused", "a disk that cannot be read has not recovered"
    disk.others[folder] = small
    run.watch.check()
    assert run.status == "running"


def test_the_warning_names_the_disk_closest_to_its_own_mark(start, disk, small_disk):
    small, folder = small_disk
    disk.free, small.free = 9 * GIB, 2 * GIB
    run = start(paths=[folder])
    run.watch.check()
    assert "9.0 GB free" in run.progress("space_warning")
    small.free = GIB // 2
    run.watch.check()
    assert folder in run.progress("space_warning")


@pytest.mark.parametrize("pauses, consequence", [(True, "pauses by itself below 2.0 GB"), (False, "can fail")])
def test_a_running_job_warns_before_the_disk_is_full(start, disk, pauses, consequence):
    run = start(pauses=pauses)
    disk.free = 9 * GIB
    run.watch.check()
    assert run.status == "running"
    warning = run.progress("space_warning")
    assert "9.0 GB free" in warning and consequence in warning
    disk.free = 50 * GIB
    run.watch.check()
    assert run.progress("space_warning") is None


def test_an_import_only_warns(start, disk):
    run = start(job_type="import", pauses=False)
    disk.free = 0
    run.watch.check()
    assert run.status == "running"
    assert "0 B free" in run.progress("space_warning")


def test_a_small_disk_uses_a_share_of_its_size(start, disk):
    run = start()
    disk.total, disk.free = 50 * GIB, 2 * GIB
    run.watch.check()
    assert run.status == "running"
    disk.free = GIB // 2
    run.watch.check()
    run.wait_for("paused")


def test_an_unreadable_disk_changes_nothing(start, monkeypatch):
    run = start()

    def unreadable(_path):
        raise OSError("gone")

    monkeypatch.setattr(disk_space_watch.shutil, "disk_usage", unreadable)
    run.watch.check()
    assert run.status == "running"


def test_process_watches_the_disk_of_every_cache_it_writes(tmp_path):
    from app_paths import default_path
    from pipeline_job import _written_folders

    given = [str(tmp_path / name) for name in ("thumbs", "media", "computed")]
    folders = _written_folders(str(tmp_path / "vireo.db"), *given)
    assert {str(tmp_path), *given, default_path("models"), default_path("embeddings")} == set(folders)
    assert default_path("computation_cache") in _written_folders(str(tmp_path / "vireo.db"), *given[:2], None)
