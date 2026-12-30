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
    def __init__(self):
        self.total, self.free = 1000 * GIB, 500 * GIB

    def usage(self, _path):
        return Usage(self.total, self.total - self.free, self.free)


@pytest.fixture
def disk(monkeypatch):
    disk = Disk()
    monkeypatch.setattr(disk_space_watch.shutil, "disk_usage", disk.usage)
    return disk


class Running:
    """A live job that stops at a checkpoint each time ``step`` is called."""

    def __init__(self, tmp_path, *, job_type="pipeline", pauses=True):
        self.runner = JobRunner()
        self.finish = threading.Event()
        self.ready = threading.Event()
        self.job_id = self.runner.start(job_type, self._work)
        assert self.ready.wait(synchronization_timeout(5))
        # Entered without its thread, so each test decides when to look at the disk.
        self.watch = DiskSpaceWatch(self.runner, self.job, [str(tmp_path / "missing")], pauses=pauses)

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


def test_a_reason_the_job_published_itself_is_kept(start, disk):
    run = start()
    disk.free = 1 * GIB
    run.watch.check()
    run.wait_for("paused")
    run.runner.push_event(run.job_id, "progress", {"pause_reason": "Paused: source offline"})
    disk.free = 20 * GIB
    run.watch.check()
    assert run.progress("pause_reason") == "Paused: source offline"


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
