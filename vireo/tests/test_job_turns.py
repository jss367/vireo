"""Long jobs step aside for a NAS transfer, and a waiting job can be put first."""

import threading

import pytest
from job_runner.turns import StepAside
from jobs import JobRunner, WorkspaceBusyError
from testing.waits import synchronization_timeout
from wait import wait_for_job_via_runner

WAIT = synchronization_timeout(10)


@pytest.fixture
def runner():
    runner = JobRunner()
    yield runner
    assert runner.shutdown()


class Loop:
    """A long job over items that never finishes until told to."""

    def __init__(self, runner, lane=None, job_type="representatives"):
        self.entered, self.stepped_aside, self.resumed = threading.Event(), threading.Event(), threading.Event()
        self.stop = threading.Event()
        self.runner, self.lane = runner, lane
        self.id = runner.start(job_type, self.work, workspace_id=1)

    def work(self, job):
        with self.runner.turn(job["id"], self.lane) as turn:
            self.entered.set()
            while not self.stop.wait(0.01):
                try:
                    turn.checkpoint()
                except StepAside:
                    self.stepped_aside.set()
                    turn.step_aside()
                    self.resumed.set()


def _transfer(runner, release, started):
    def work(job):
        if runner.wait_for_workspace_transfer(job["id"]):
            started.set()
            assert release.wait(WAIT)
    return runner.start("move-folder", work, workspace_id=1, workspace_transfer_batch="import")


def test_long_job_steps_aside_for_a_transfer_and_continues(runner):
    loop = Loop(runner)
    release, started = threading.Event(), threading.Event()
    assert loop.entered.wait(WAIT)
    transfer = _transfer(runner, release, started)
    try:
        assert started.wait(WAIT)
        waiting = wait_for(lambda: runner.get(loop.id).get("waiting_on"))
        assert [j["id"] for j in waiting] == [transfer]
        assert runner.get(loop.id)["status"] == "running"
        assert not loop.resumed.is_set()
    finally:
        release.set()
    assert loop.resumed.wait(WAIT)
    assert "waiting_on" not in runner.get(loop.id)
    loop.stop.set()
    assert wait_for_job_via_runner(runner, loop.id)["status"] == "completed"


def test_long_job_keeps_working_while_something_else_holds_the_transfer(runner):
    """Stepping aside early would only leave the computer idle."""
    loop = Loop(runner)
    other, release, started = threading.Event(), threading.Event(), threading.Event()
    assert loop.entered.wait(WAIT)
    pipeline = runner.start("pipeline", lambda job: other.wait(WAIT), workspace_id=1)
    transfer = _transfer(runner, release, started)
    try:
        wait_for(lambda: runner.get(transfer).get("waiting_on"))
        assert not loop.stepped_aside.wait(0.3)
        other.set()
        wait_for_job_via_runner(runner, pipeline)
        assert started.wait(WAIT)
    finally:
        other.set()
        release.set()
        loop.stop.set()
    assert wait_for_job_via_runner(runner, transfer)["status"] == "completed"


def test_paused_long_job_does_not_hold_up_a_transfer(runner):
    loop = Loop(runner)
    release, started = threading.Event(), threading.Event()
    assert loop.entered.wait(WAIT)
    assert runner.pause_job(loop.id)
    wait_for(lambda: runner.get(loop.id)["status"] == "paused")
    transfer = _transfer(runner, release, started)
    try:
        assert started.wait(WAIT)
        # Resuming during the transfer waits for it to end.
        assert runner.resume_job(loop.id)
        assert not loop.resumed.wait(0.3)
    finally:
        release.set()
    assert wait_for_job_via_runner(runner, transfer)["status"] == "completed"
    assert loop.resumed.wait(WAIT)
    loop.stop.set()


def test_parked_job_still_refuses_an_exclusive_edit(runner):
    """A parked job can go on at any moment, in the middle of the edit."""
    loop = Loop(runner)
    assert loop.entered.wait(WAIT)
    assert runner.pause_job(loop.id)
    wait_for(lambda: runner.get(loop.id).get("parked"))
    with pytest.raises(WorkspaceBusyError), runner.workspace_mutation(1, exclusive=True):
        pass
    assert runner.resume_job(loop.id)
    loop.stop.set()


def test_paused_transfer_releases_the_jobs_that_stepped_aside(runner):
    loop = Loop(runner)
    release, started, held = threading.Event(), threading.Event(), threading.Event()
    assert loop.entered.wait(WAIT)
    with runner.workspace_mutation(1):
        transfer = _transfer(runner, release, started)
        assert loop.stepped_aside.wait(WAIT)
        assert not held.is_set()
        assert runner.pause_job(transfer)
        assert loop.resumed.wait(WAIT)
    release.set()
    loop.stop.set()
    wait_for_job_via_runner(runner, loop.id)
    assert runner.resume_job(transfer)
    assert wait_for_job_via_runner(runner, transfer)["status"] == "completed"


def test_send_to_nas_waits_for_a_long_job_instead_of_being_refused(runner):
    loop = Loop(runner)
    sent = threading.Event()
    assert loop.entered.wait(WAIT)

    def send():
        return runner.start_singleton("send-to-nas", lambda job: sent.set() or {"ok": True},
                                      singleton_key="archive", workspace_id=1, exclusive_workspace=True)[0]

    assert wait_for_job_via_runner(runner, send())["result"] == {"ok": True}
    assert sent.is_set()
    assert loop.resumed.wait(WAIT)
    hold = threading.Event()
    export = runner.start("export", lambda job: hold.wait(WAIT), workspace_id=1)
    try:
        with pytest.raises(WorkspaceBusyError):
            send()
    finally:
        hold.set()
        loop.stop.set()
    wait_for_job_via_runner(runner, export)


def test_run_next_goes_ahead_of_the_running_job_and_the_rest(runner):
    order = []
    first = Loop(runner, lane="comparison")
    assert first.entered.wait(WAIT)

    def short(name):
        def work(job):
            with runner.turn(job["id"], "comparison"):
                order.append(name)
        return runner.start("representatives", work, workspace_id=1)

    second, third = short("second"), short("third")
    wait_for(lambda: runner.get(third).get("can_run_next"))
    assert runner.run_next(third)
    assert wait_for_job_via_runner(runner, third)["status"] == "completed"
    assert first.resumed.wait(WAIT)
    # The interrupted job is the oldest, so it goes on before the second.
    assert order == ["third"]
    assert not runner.run_next(first.id)
    first.stop.set()
    assert wait_for_job_via_runner(runner, second)["status"] == "completed"
    assert order == ["third", "second"]


def test_job_cancelled_while_it_waits_never_takes_its_turn(runner):
    first = Loop(runner, lane="comparison")
    assert first.entered.wait(WAIT)
    waiting = Loop(runner, lane="comparison")
    wait_for(lambda: runner.get(waiting.id).get("waiting_on"))
    assert runner.cancel_job(waiting.id)
    assert wait_for_job_via_runner(runner, waiting.id)["status"] == "cancelled"
    assert not waiting.entered.is_set()
    first.stop.set()


def test_run_next_moves_a_queued_process_run_to_the_front(runner):
    release, order = threading.Event(), []
    running = [runner.enqueue_pipeline(lambda job: release.wait(WAIT), workspace_id=1) for _ in range(2)]
    queued = [runner.enqueue_pipeline(lambda job, n=n: order.append(n), workspace_id=1) for n in range(3)]
    try:
        assert [runner.get(i)["queue_position"] for i in queued] == [1, 2, 3]
        assert not runner.get(queued[0])["can_run_next"]
        assert runner.run_next(queued[2])
        assert [runner.get(i)["queue_position"] for i in queued] == [2, 3, 1]
        assert runner._queue.order_locked()[0] == queued[2]
    finally:
        release.set()
    for job_id in running + queued:
        assert wait_for_job_via_runner(runner, job_id)["status"] == "completed"
    assert sorted(order) == [0, 1, 2]


def test_run_next_endpoint_reports_jobs_that_are_not_waiting(app_and_db):
    app, _db = app_and_db
    client, runner = app.test_client(), app._job_runner
    assert client.post("/api/jobs/missing/run-next").status_code == 404
    first = Loop(runner, lane="comparison")
    assert first.entered.wait(WAIT)
    assert client.post(f"/api/jobs/{first.id}/run-next").status_code == 409
    second = Loop(runner, lane="comparison")
    wait_for(lambda: runner.get(second.id).get("can_run_next"))
    assert client.post(f"/api/jobs/{second.id}/run-next").json["run_next"] is True
    assert second.entered.wait(WAIT)
    second.stop.set()
    first.stop.set()
    for loop in (second, first):
        assert wait_for_job_via_runner(runner, loop.id)["status"] == "completed"


def wait_for(check):
    """Poll until ``check`` returns something true, and return it."""
    pause = threading.Event()
    for _ in range(int(WAIT / 0.01)):
        value = check()
        if value:
            return value
        pause.wait(0.01)
    raise AssertionError("Condition not reached")
