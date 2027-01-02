# vireo/tests/test_jobs.py
import inspect
import logging
import os
import sys
import threading
import time

import pytest
from job_runner.options import JobVisibility
from job_type_names import job_type_name
from testing.waits import synchronization_timeout

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
sys.path.insert(0, os.path.dirname(__file__))

from wait import wait_for_job, wait_for_job_via_runner


def test_job_runner_starts_and_completes(tmp_path):
    """JobRunner runs a function in a background thread and tracks completion."""
    from jobs import JobRunner

    runner = JobRunner()

    def work(job):
        job['progress']['total'] = 3
        for i in range(3):
            job['progress']['current'] = i + 1
            time.sleep(0.01)
        return {'items': 3}

    job_id = runner.start('test', work, config={'note': 'hello'}, pausable=False)
    assert job_id is not None

    job = wait_for_job_via_runner(runner, job_id)
    assert job['status'] == 'completed'
    assert job['result'] == {'items': 3}
    assert job['progress']['current'] == 3


@pytest.mark.parametrize("admission", ["start", "singleton", "pipeline"])
def test_workspace_transfer_reservation_blocks_job_admission(admission):
    from jobs import JobRunner, WorkspaceBusyError

    runner = JobRunner()
    release = threading.Event()
    called = threading.Event()
    transfer, _, _ = runner.start_singleton(
        "send-to-nas", lambda job: release.wait(synchronization_timeout(10)), singleton_key="archive",
        workspace_id=1, exclusive_workspace=True,
    )

    def admit(workspace_id):
        if admission == "start":
            return runner.start("export", lambda job: called.set(), workspace_id=workspace_id)
        if admission == "singleton":
            return runner.start_singleton("export", lambda job: called.set(), workspace_id=workspace_id,
                                          singleton_key="export")[0]
        return runner.enqueue_pipeline(lambda job: called.set(), workspace_id=workspace_id)

    try:
        with pytest.raises(WorkspaceBusyError, match="NAS transfer"):
            admit(1)
        assert not called.is_set()
        other = admit(2)
        assert wait_for_job_via_runner(runner, other)["status"] == "completed"
        assert called.is_set()
    finally:
        release.set()
        wait_for_job_via_runner(runner, transfer)
    assert wait_for_job_via_runner(runner, admit(1))["status"] == "completed"
    runner.shutdown()


_TRANSFER_TREES = [os.path.join(os.sep, "staging", "import-a", "trip"), os.path.join(os.sep, "NAS", "trip")]


def _start_transfer(runner, release, paths=_TRANSFER_TREES):
    return runner.start_singleton(
        "send-to-nas", lambda job: release.wait(synchronization_timeout(10)), singleton_key="archive",
        workspace_id=1, exclusive_workspace=True, workspace_paths=paths,
    )[0]


@pytest.mark.parametrize("admission", ["start", "singleton", "pipeline"])
def test_job_declaring_other_folders_runs_beside_a_transfer(admission):
    """An import into other folders need not wait for a NAS send to finish."""
    from jobs import JobRunner, WorkspaceBusyError

    runner = JobRunner()
    release = threading.Event()
    transfer = _start_transfer(runner, release)

    def admit(paths, key):
        if admission == "start":
            return runner.start("import", lambda job: None, workspace_id=1, workspace_paths=paths)
        if admission == "singleton":
            return runner.start_singleton("import", lambda job: None, workspace_id=1,
                                          singleton_key=key, workspace_paths=paths)[0]
        return runner.enqueue_pipeline(lambda job: None, workspace_id=1, workspace_paths=paths)

    try:
        elsewhere = [os.path.join(os.sep, "card"), os.path.join(os.sep, "staging", "import-b", "trip")]
        job_id = admit(elsewhere, "elsewhere")
        assert wait_for_job_via_runner(runner, job_id)["status"] == "completed"
        # A sibling whose name merely starts with the transfer's is another folder.
        job_id = admit([os.path.join(os.sep, "NAS", "trip-2")], "sibling")
        assert wait_for_job_via_runner(runner, job_id)["status"] == "completed"
        # The NAS folder the send merges into, a parent of it, the staged
        # originals in a different case, and a job that declares nothing all
        # still wait.
        nas_parent = os.path.join(os.sep, "NAS")
        with pytest.raises(WorkspaceBusyError, match=r"it is moving .*trip, which this job also uses"):
            admit([nas_parent], "parent")
        with pytest.raises(WorkspaceBusyError, match="which this job also uses"):
            admit([os.path.join(os.sep, "Staging", "Import-A", "trip", "DCIM")], "inside")
        with pytest.raises(WorkspaceBusyError, match="before starting another job"):
            admit(None, "undeclared")
    finally:
        release.set()
        wait_for_job_via_runner(runner, transfer)
        runner.shutdown()


def test_transfer_without_declared_folders_refuses_every_job():
    from jobs import JobRunner, WorkspaceBusyError

    runner = JobRunner()
    release = threading.Event()
    transfer = _start_transfer(runner, release, paths=None)
    try:
        with pytest.raises(WorkspaceBusyError, match="NAS transfer"):
            runner.start("import", lambda job: None, workspace_id=1,
                         workspace_paths=[os.path.join(os.sep, "elsewhere")])
    finally:
        release.set()
        wait_for_job_via_runner(runner, transfer)
        runner.shutdown()


def test_job_admitted_beside_a_transfer_still_keeps_the_next_transfer_out():
    from jobs import JobRunner, WorkspaceBusyError

    runner = JobRunner()
    release_transfer, release_import = threading.Event(), threading.Event()
    transfer = _start_transfer(runner, release_transfer)
    imported = runner.start("import", lambda job: release_import.wait(synchronization_timeout(10)),
                            workspace_id=1, workspace_paths=[os.path.join(os.sep, "card")])
    try:
        release_transfer.set()
        wait_for_job_via_runner(runner, transfer)
        with pytest.raises(WorkspaceBusyError, match=f'busy with the "{job_type_name("import")}" job'):
            runner.start_singleton("send-to-nas", lambda job: None, singleton_key="next",
                                   workspace_id=1, exclusive_workspace=True,
                                   workspace_paths=[os.path.join(os.sep, "other")])
    finally:
        release_transfer.set()
        release_import.set()
        wait_for_job_via_runner(runner, imported)
        runner.shutdown()


def test_deferred_mutation_runs_beside_a_transfer_but_not_a_deletion():
    """An import request is checked by its job, not refused by the hook.

    Its reservation still keeps a new transfer out while it runs, and a
    workspace deletion still refuses it.
    """
    from jobs import JobRunner, WorkspaceBusyError

    runner = JobRunner()
    release = threading.Event()
    transfer = _start_transfer(runner, release)
    try:
        with runner.workspace_mutation(1, label="the request POST /api/jobs/import-photos",
                                       defer_transfer_check=True):
            pass
        with pytest.raises(WorkspaceBusyError):
            with runner.workspace_mutation(1):
                pytest.fail("Undeferred mutation entered during transfer")
    finally:
        release.set()
        wait_for_job_via_runner(runner, transfer)
    with runner.workspace_mutation(1, label="the request POST /api/jobs/import-photos",
                                   defer_transfer_check=True):
        with pytest.raises(WorkspaceBusyError, match="POST /api/jobs/import-photos"):
            runner.start_singleton("send-to-nas", lambda job: None, singleton_key="archive",
                                   workspace_id=1, exclusive_workspace=True)
    with runner.workspace_mutation(1, exclusive=True):
        with pytest.raises(WorkspaceBusyError):
            with runner.workspace_mutation(1, defer_transfer_check=True):
                pytest.fail("Mutation entered a workspace being deleted")
    runner.shutdown()


def test_automatic_transfer_registers_beside_a_running_transfer_and_waits():
    """A chained NAS move of an import admitted mid-send queues behind it."""
    from jobs import JobRunner

    runner = JobRunner()
    release = threading.Event()
    moved = threading.Event()
    transfer = _start_transfer(runner, release)

    def move(job):
        if runner.wait_for_workspace_transfer(job["id"]):
            moved.set()

    job_id = runner.start("move-folder", move, workspace_id=1, workspace_transfer_batch="b",
                          workspace_paths=list(_TRANSFER_TREES))
    try:
        assert not moved.wait(0.3)
        release.set()
        assert wait_for_job_via_runner(runner, job_id)["status"] == "completed"
        assert moved.is_set()
    finally:
        release.set()
        wait_for_job_via_runner(runner, transfer)
        runner.shutdown()


@pytest.mark.parametrize("folder_template,expected_leaf", [("", "day"), ("%Y-%m-%d", None)])
def test_move_declares_the_tree_it_writes(tmp_path, folder_template, expected_leaf):
    """A date-organized move writes under the destination itself, not one leaf of it."""
    from services.folder_moves import FolderMoveRequest, FolderMoves

    started = {}

    class Runner:
        def start(self, *args, **kwargs):
            started.update(kwargs)
            return "job"

    source, destination = tmp_path / "staging" / "day", tmp_path / "NAS"
    request = FolderMoveRequest(
        folder_id=1, source_path=str(source), destination=str(destination),
        display_dest=str(destination), resolved_destination=str(destination / "day"),
        merge=False, folder_template=folder_template,
    )
    moves = FolderMoves(get_runner=lambda: None, get_db=lambda: None, db_path="",
                        config={}, invalidate_missing_originals=lambda *a, **k: None)
    moves.start_job(Runner(), 1, request)
    landing = destination / expected_leaf if expected_leaf else destination
    assert started["workspace_paths"] == [os.path.realpath(source), os.path.realpath(landing)]


def test_paths_overlap_compares_whole_folder_names():
    from job_runner.reservations import paths_overlap

    root = os.sep
    assert paths_overlap(os.path.join(root, "a", "b"), os.path.join(root, "a", "b", "c"))
    assert paths_overlap(os.path.join(root, "a", "b", "c"), os.path.join(root, "a", "b"))
    assert paths_overlap(os.path.join(root, "a", "b") + os.sep, os.path.join(root, "A", "B"))
    assert not paths_overlap(os.path.join(root, "a", "b"), os.path.join(root, "a", "bc"))
    assert paths_overlap(root, os.path.join(root, "a"))


def test_workspace_transfer_reservation_covers_pipeline_persistence(monkeypatch):
    from jobs import JobRunner, WorkspaceBusyError

    runner = JobRunner()
    entered, release = threading.Event(), threading.Event()
    errors = []

    def persist(*args, **kwargs):
        entered.set()
        assert release.wait(synchronization_timeout(10))
        raise OSError("database unavailable")

    monkeypatch.setattr(runner, "_enqueue_pipeline_admitted", persist)

    def enqueue():
        try:
            runner.enqueue_pipeline(lambda job: None, workspace_id=1)
        except OSError as e:
            errors.append(str(e))

    thread = threading.Thread(target=enqueue)
    thread.start()
    try:
        assert entered.wait(synchronization_timeout(10))
        with pytest.raises(WorkspaceBusyError, match="a Process run being added to the queue"):
            runner.start_singleton("send-to-nas", lambda job: None, singleton_key="archive",
                                   workspace_id=1, exclusive_workspace=True)
    finally:
        release.set()
        thread.join(timeout=synchronization_timeout(10))
    assert errors == ["database unavailable"]
    assert not runner._queue.admissions
    transfer, _, _ = runner.start_singleton("send-to-nas", lambda job: None, singleton_key="archive",
                                            workspace_id=1, exclusive_workspace=True)
    assert wait_for_job_via_runner(runner, transfer)["status"] == "completed"
    runner.shutdown()


def test_waiting_transfer_names_the_jobs_it_waits_for():
    """A chained NAS move says which job holds it back, and stops saying so once admitted."""
    from jobs import JobRunner

    runner = JobRunner()
    scan_release = threading.Event()
    phrases = []
    waiting_seen = []
    admitted = threading.Event()
    reported = threading.Event()
    scan = runner.start("scan", lambda job: scan_release.wait(synchronization_timeout(10)), workspace_id=1)

    def move(job):
        def report(phrase):
            phrases.append(phrase)
            waiting_seen.append(list(job["waiting_on"]))
            reported.set()

        if runner.wait_for_workspace_transfer(job["id"], on_blocked=report):
            admitted.set()
            return {"waiting_on_after": job.get("waiting_on")}
        return None

    move_id = runner.start("move-folder", move, workspace_id=1, workspace_transfer_batch="b")
    try:
        assert reported.wait(synchronization_timeout(10))
        assert not admitted.wait(0.3)
        assert phrases == [f'the "{job_type_name("scan")}" job (running)']
        assert waiting_seen == [[{"id": scan, "type": "scan", "status": "running"}]]
        scan_release.set()
        finished = wait_for_job_via_runner(runner, move_id)
        assert finished["status"] == "completed"
        assert finished["result"] == {"waiting_on_after": None}
        assert "waiting_on" not in finished
        # The phrase is published once per change, not on every poll.
        assert phrases == [f'the "{job_type_name("scan")}" job (running)']
    finally:
        scan_release.set()
        wait_for_job_via_runner(runner, scan)
        runner.shutdown()


def test_automatic_transfer_batches_wait_and_hold_reservation_between_siblings():
    from jobs import JobRunner, WorkspaceBusyError

    runner = JobRunner()
    parent_release, a_release, b_release = threading.Event(), threading.Event(), threading.Event()
    a_started, b_started = threading.Event(), threading.Event()
    a_lock = threading.Lock()
    parent = runner.start("pipeline", lambda job: parent_release.wait(10), workspace_id=1)

    def transfer(job, group):
        assert runner.wait_for_workspace_transfer(job["id"])
        if group == "a":
            with a_lock:
                a_started.set()
                assert a_release.wait(10)
        else:
            b_started.set()
            assert b_release.wait(10)

    ids = [runner.start("move-folder", lambda job, group=group: transfer(job, group),
                        workspace_id=1, workspace_transfer_batch=group)
           for group in ("a", "b", "a")]
    try:
        assert not a_started.is_set() and not b_started.is_set()
        parent_release.set()
        wait_for_job_via_runner(runner, parent)
        assert a_started.wait(10)
        assert not b_started.is_set()
        with pytest.raises(WorkspaceBusyError):
            runner.start("export", lambda job: None, workspace_id=1)
        a_release.set()
        for job_id in (ids[0], ids[2]):
            assert wait_for_job_via_runner(runner, job_id)["status"] == "completed"
        assert b_started.wait(10)
        with pytest.raises(WorkspaceBusyError):
            with runner.workspace_mutation(1):
                pytest.fail("Synchronous mutation entered during transfer")
    finally:
        parent_release.set()
        a_release.set()
        b_release.set()
        runner.shutdown(timeout=10)
    assert not any(j.get("status") == "running" for j in runner.list_jobs())


def test_automatic_transfer_can_cancel_while_waiting_for_processing():
    from jobs import JobRunner

    runner = JobRunner()
    release = threading.Event()
    parent = runner.start("pipeline", lambda job: release.wait(synchronization_timeout(10)), workspace_id=1)
    entered = threading.Event()

    def transfer(job):
        if runner.wait_for_workspace_transfer(job["id"]):
            entered.set()

    job_id = runner.start("move-folder", transfer, workspace_id=1, workspace_transfer_batch="a")
    try:
        assert runner.cancel_job(job_id)
        assert wait_for_job_via_runner(runner, job_id)["status"] == "cancelled"
        assert not entered.is_set()
    finally:
        release.set()
        wait_for_job_via_runner(runner, parent)
        runner.shutdown()


def test_exclusive_workspace_mutation_blocks_job_admission_and_releases():
    from jobs import JobRunner, WorkspaceBusyError

    runner = JobRunner()
    with runner.workspace_mutation(1, exclusive=True):
        with pytest.raises(WorkspaceBusyError):
            runner.start("import", lambda job: None, workspace_id=1)
        with pytest.raises(WorkspaceBusyError):
            runner.enqueue_pipeline(lambda job: None, workspace_id=1)
        with pytest.raises(WorkspaceBusyError):
            with runner.workspace_mutation(1):
                pytest.fail("Mutation entered a workspace being deleted")
    job_id = runner.start("import", lambda job: None, workspace_id=1)
    assert wait_for_job_via_runner(runner, job_id)["status"] == "completed"
    assert not runner._reservations.exclusive
    assert not runner._reservations.mutations
    runner.shutdown()


def test_busy_rejection_names_the_request_holding_the_workspace():
    """A transfer refused for a synchronous reservation names it.

    Nothing else in the UI shows such a reservation, so "wait for running
    jobs" with no job running gave the user nothing to wait for.
    """
    from jobs import JobRunner, WorkspaceBusyError

    runner = JobRunner()
    with runner.workspace_mutation(1, label="the request POST /api/batch/flag"):
        with pytest.raises(WorkspaceBusyError) as excinfo:
            runner.start_singleton("send-to-nas", lambda job: None, singleton_key="archive",
                                   workspace_id=1, exclusive_workspace=True)
    message = str(excinfo.value)
    assert "the request POST /api/batch/flag (running for 0 s)" in message
    assert "stuck" not in message
    runner.shutdown()


def test_busy_rejection_names_long_running_request_and_logs_its_stack(monkeypatch, caplog):
    import job_runner.reservations as reservations_module
    from jobs import JobRunner, WorkspaceBusyError

    runner = JobRunner()
    holder_entered, release = threading.Event(), threading.Event()

    def hold():
        with runner.workspace_mutation(1, label="the request POST /api/hung"):
            holder_entered.set()
            release.wait(synchronization_timeout(10))

    thread = threading.Thread(target=hold)
    thread.start()
    try:
        assert holder_entered.wait(10)
        monkeypatch.setattr(reservations_module, "STALE_WORKSPACE_MUTATION_SECS", 0)
        with caplog.at_level("WARNING", logger="jobs"):
            with pytest.raises(WorkspaceBusyError, match="taking longer than usual") as excinfo:
                runner.start_singleton("send-to-nas", lambda job: None, singleton_key="archive",
                                       workspace_id=1, exclusive_workspace=True)
    finally:
        release.set()
        thread.join(timeout=synchronization_timeout(10))
    assert "stuck" not in str(excinfo.value)
    assert "restart" not in str(excinfo.value)
    # The holder's current stack remains available for diagnosis.
    assert any("in hold" in r.getMessage() and "/api/hung" in r.getMessage() for r in caplog.records)
    assert not runner._reservations.mutations
    runner.shutdown()


def test_busy_rejection_names_running_jobs():
    from jobs import JobRunner, WorkspaceBusyError

    runner = JobRunner()
    release = threading.Event()
    export = runner.start("export", lambda job: release.wait(synchronization_timeout(10)), workspace_id=1)
    try:
        with pytest.raises(WorkspaceBusyError, match=rf'busy with the "{job_type_name("export")}" job \(running'):
            runner.start_singleton("send-to-nas", lambda job: None, singleton_key="archive",
                                   workspace_id=1, exclusive_workspace=True)
    finally:
        release.set()
        wait_for_job_via_runner(runner, export)
        runner.shutdown()


def test_describe_job_and_durations():
    from jobs import describe_job, describe_jobs, format_duration

    assert format_duration(5) == "5 s"
    assert format_duration(240) == "4 min"
    assert format_duration(3 * 3600 + 120) == "3 h 2 min"
    assert format_duration(7200) == "2 h"
    assert describe_job({"type": "missing_originals_scan", "status": "queued"}) == (
        f'the "{job_type_name("missing_originals_scan")}" job (queued)')
    assert describe_jobs([{"type": "export", "status": "paused"}, {"type": "batch-delete", "status": "queued"}]) == (
        f'the "{job_type_name("export")}" job (paused) and the "{job_type_name("batch-delete")}" job (queued)')


def test_job_runner_shutdown_cancels_and_joins_workers():
    """Teardown owns worker lifetime and refuses work after it begins."""
    from jobs import JobRunner

    runner = JobRunner()
    started = threading.Event()
    stopped = threading.Event()

    def work(job):
        started.set()
        while not runner.cancellation_requested(job["id"]):
            time.sleep(0.01)
        stopped.set()
        return {}

    job_id = runner.start("test", work, pausable=False)
    assert started.wait(timeout=synchronization_timeout(2))
    with runner._lock:
        runner._queue.schedule_retry_locked()

    assert runner.shutdown(timeout=2) is True
    assert stopped.is_set()
    assert runner.get(job_id)["status"] == "cancelled"
    assert not runner._workers.threads

    with pytest.raises(RuntimeError, match="shut down"):
        runner.start("late", lambda _job: {}, pausable=False)


def test_job_runner_shutdown_joins_after_queued_cancel_failure(monkeypatch):
    """A locked queued row cannot bypass the bounded worker join."""
    from jobs import JobRunner

    runner = JobRunner()
    stopped = threading.Event()

    def work(job):
        while not runner.cancellation_requested(job["id"]):
            time.sleep(0.01)
        stopped.set()

    runner.start("test", work, pausable=False)
    runner._queue.queued["queued"] = {}
    observed_timeouts = []

    def fail_cancel(_job_id, *, promote_after_cancel, db_timeout):
        observed_timeouts.append(db_timeout)
        raise RuntimeError("database is locked")

    monkeypatch.setattr(runner, "cancel_job", fail_cancel)

    assert runner.shutdown(timeout=2) is False
    assert stopped.is_set()
    assert observed_timeouts and 0 < observed_timeouts[0] <= 2
    assert not runner._workers.threads
    with runner._lock:
        runner._queue.queued.clear()


def _wait_for_status(runner, job_id, status, timeout=3.0):
    timeout = synchronization_timeout(timeout)
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        job = runner.get(job_id)
        if job and job.get("status") == status:
            return job
        time.sleep(0.01)
    raise AssertionError(
        f"job {job_id} did not reach {status}; last={runner.get(job_id)!r}"
    )


@pytest.mark.parametrize("action", ["resume", "cancel"])
def test_pause_during_final_work_is_honored_before_completion(action):
    from jobs import JobRunner

    runner = JobRunner()
    started = threading.Event()
    release = threading.Event()
    resources_released = threading.Event()

    def work(job):
        try:
            started.set()
            assert release.wait(synchronization_timeout(3))
            return {"items": 1}
        finally:
            resources_released.set()

    job_id = runner.start("test", work, pausable=True)
    try:
        assert started.wait(synchronization_timeout(3))
        assert runner.pause_job(job_id)
        release.set()
        _wait_for_status(runner, job_id, "paused")
        assert resources_released.is_set()
        assert not any(e["type"] == "complete" for e in runner.get_events(job_id))
        assert getattr(runner, f"{action}_job")(job_id)
        job = wait_for_job_via_runner(runner, job_id)
        assert job["status"] == ("completed" if action == "resume" else "cancelled")
        assert job["result"] == {"items": 1}
    finally:
        release.set()
        runner.shutdown(timeout=3)


def test_pausable_job_stops_at_checkpoint_and_resumes():
    """Paused work retains its local state and continues after Resume."""
    from jobs import JobRunner

    runner = JobRunner()
    progress = {"count": 0}
    finish = threading.Event()

    def work(job):
        while not finish.is_set():
            if runner.is_cancelled(job["id"]):
                break
            progress["count"] += 1
            time.sleep(0.01)
        return {"count": progress["count"]}

    job_id = runner.start("scan", work, pausable=True)
    deadline = time.monotonic() + 2
    while progress["count"] < 3 and time.monotonic() < deadline:
        time.sleep(0.01)

    assert runner.pause_job(job_id) is True
    _wait_for_status(runner, job_id, "paused")
    paused_count = progress["count"]
    time.sleep(0.1)
    assert progress["count"] == paused_count

    assert runner.resume_job(job_id) is True
    finish.set()
    job = wait_for_job_via_runner(runner, job_id)
    assert job["status"] == "completed"
    assert job["result"]["count"] >= paused_count
    status_events = [
        event["data"]["status"]
        for event in runner.get_events(job_id)
        if event["type"] == "status"
    ]
    assert status_events == ["pausing", "paused", "running"]


def test_pipeline_pause_gate_waits_for_every_active_worker():
    """A pipeline is not reported paused while one worker is still in-flight."""
    from jobs import JobRunner
    from pipeline_job import _PipelinePauseGate

    runner = JobRunner()
    release_slow_worker = threading.Event()
    slow_worker_started = threading.Event()
    stop = threading.Event()
    counts = {"fast": 0, "slow": 0}

    def work(job):
        gate = _PipelinePauseGate(runner, job["id"])
        gate.register_many(("fast", "slow"))

        def fast_worker():
            try:
                while True:
                    if gate.checkpoint("fast") or stop.is_set():
                        return
                    counts["fast"] += 1
                    time.sleep(0.005)
            finally:
                gate.unregister("fast")

        def slow_worker():
            try:
                # Simulate a model/GPU batch that cannot be interrupted until
                # it reaches its next safe boundary.
                slow_worker_started.set()
                assert release_slow_worker.wait(timeout=synchronization_timeout(3))
                while True:
                    if gate.checkpoint("slow") or stop.is_set():
                        return
                    counts["slow"] += 1
                    time.sleep(0.005)
            finally:
                gate.unregister("slow")

        threads = [
            threading.Thread(target=fast_worker),
            threading.Thread(target=slow_worker),
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=synchronization_timeout(5))
            assert not thread.is_alive()
        return dict(counts)

    job_id = runner.start("pipeline", work, pausable=True)
    assert slow_worker_started.wait(timeout=synchronization_timeout(2))
    deadline = time.monotonic() + 2
    while counts["fast"] < 3 and time.monotonic() < deadline:
        time.sleep(0.01)

    assert runner.pause_job(job_id) is True
    time.sleep(0.05)
    assert runner.get(job_id)["status"] == "pausing"

    release_slow_worker.set()
    _wait_for_status(runner, job_id, "paused")
    paused_counts = dict(counts)
    time.sleep(0.05)
    assert counts == paused_counts

    assert runner.resume_job(job_id) is True
    stop.set()
    job = wait_for_job_via_runner(runner, job_id)
    assert job["status"] == "completed"


def test_pause_status_events_stay_ordered_through_completion():
    """Competing pause and worker transitions cannot publish stale states."""
    from jobs import JobRunner

    runner = JobRunner()
    work_started = threading.Event()
    enter_checkpoint = threading.Event()
    checkpoint_reached = threading.Event()
    pausing_published = threading.Event()
    release_pausing = threading.Event()
    original_publish = runner._streams.publish_status_locked

    def controlled_publish(job, status):
        original_publish(job, status)
        if status == "pausing":
            pausing_published.set()
            assert release_pausing.wait(timeout=synchronization_timeout(2))

    runner._streams.publish_status_locked = controlled_publish

    def work(job):
        work_started.set()
        assert enter_checkpoint.wait(timeout=synchronization_timeout(2))
        checkpoint_reached.set()
        runner.is_cancelled(job["id"])
        return {}

    job_id = runner.start("scan", work, pausable=True)
    assert work_started.wait(timeout=synchronization_timeout(2))

    pause_result = []
    pause_thread = threading.Thread(
        target=lambda: pause_result.append(runner.pause_job(job_id))
    )
    pause_thread.start()
    assert pausing_published.wait(timeout=synchronization_timeout(2))

    # Let the worker race for the same lock while the pausing transition is
    # still publishing. It must not overtake that event with "paused".
    enter_checkpoint.set()
    assert checkpoint_reached.wait(timeout=synchronization_timeout(2))
    release_pausing.set()
    pause_thread.join(timeout=synchronization_timeout(2))
    assert not pause_thread.is_alive()
    assert pause_result == [True]

    _wait_for_status(runner, job_id, "paused")
    assert runner.resume_job(job_id) is True
    assert wait_for_job_via_runner(runner, job_id)["status"] == "completed"

    transitions = [
        (event["type"], event["data"]["status"])
        for event in runner.get_events(job_id)
        if event["type"] in ("status", "complete")
    ]
    assert transitions == [
        ("status", "pausing"),
        ("status", "paused"),
        ("status", "running"),
        ("complete", "completed"),
    ]


def test_cancel_paused_job_wakes_worker_and_marks_cancelled():
    """Cancel must not leave a paused worker sleeping forever."""
    from jobs import JobRunner

    runner = JobRunner()

    def work(job):
        while True:
            if runner.is_cancelled(job["id"]):
                return {"stopped": True}
            time.sleep(0.01)

    job_id = runner.start("import", work, pausable=True)
    assert runner.pause_job(job_id) is True
    _wait_for_status(runner, job_id, "paused")
    assert runner.cancel_job(job_id) is True

    job = wait_for_job_via_runner(runner, job_id)
    assert job["status"] == "cancelled"
    assert job["result"] == {"stopped": True}


def test_non_pausable_job_rejects_pause():
    """The UI capability flag is backed by runner enforcement."""
    from jobs import JobRunner

    runner = JobRunner()
    release = threading.Event()

    def work(_job):
        release.wait(timeout=synchronization_timeout(2))
        return {}

    job_id = runner.start("test", work, pausable=False)
    assert runner.pause_job(job_id) is False
    assert runner.get(job_id)["pausable"] is False
    release.set()
    assert wait_for_job_via_runner(runner, job_id)["status"] == "completed"


def test_job_runner_tracks_failure(tmp_path):
    """JobRunner marks job as failed when work function raises."""
    from jobs import JobRunner

    runner = JobRunner()

    def failing_work(job):
        raise ValueError("something broke")

    job_id = runner.start('test', failing_work, pausable=False)

    job = wait_for_job_via_runner(runner, job_id)
    assert job['status'] == 'failed'
    assert len(job['errors']) >= 1
    assert 'something broke' in job['errors'][0]


def test_job_runner_does_not_duplicate_preexisting_errors():
    """When work_fn records its own errors into job['errors'] and then raises
    with the same message, the failure handler must not double-count it.

    Pipelines do exactly this: stages append to job['errors'] directly, and
    run_pipeline_job re-raises with errors[0]. Without the dedupe, the error
    shows up twice and inflates error_count in job_history.
    """
    from jobs import JobRunner

    runner = JobRunner()

    def failing_work(job):
        job['errors'].append("[model_loader] Fatal: model_path must not be empty")
        raise RuntimeError("[model_loader] Fatal: model_path must not be empty")

    job_id = runner.start('test', failing_work, pausable=False)

    wait_for_job_via_runner(runner, job_id)

    job = runner.get(job_id)
    assert job['status'] == 'failed'
    # Exactly one error entry — the one the work function already recorded.
    assert job['errors'] == [
        "[model_loader] Fatal: model_path must not be empty"
    ], f"Expected single error entry, got: {job['errors']}"


def test_job_runner_still_records_novel_exception_text():
    """If the exception from work_fn is *different* from any pre-recorded
    error, it should still be appended (the dedupe is targeted, not blanket).
    """
    from jobs import JobRunner

    runner = JobRunner()

    def failing_work(job):
        job['errors'].append("stage warning: something odd")
        raise RuntimeError("orchestrator failure: unexpected state")

    job_id = runner.start('test', failing_work, pausable=False)

    wait_for_job_via_runner(runner, job_id)

    job = runner.get(job_id)
    assert job['status'] == 'failed'
    assert len(job['errors']) == 2
    assert "stage warning: something odd" in job['errors']
    assert "orchestrator failure: unexpected state" in job['errors']


def test_job_result_ok_false_marks_failed(tmp_path):
    """A work function that returns normally but signals failure via
    {"ok": False, "errors": [...]} must be recorded as 'failed', not
    'completed' — and its result errors must be folded into error_count.

    This is the move-folder case: rsync times out, move_folder returns
    {"moved": 0, "errors": [...]} (no exception), and the run used to read
    as "completed, 0 errors" in history.
    """
    from jobs import JobRunner

    runner = JobRunner()

    def work(job):
        return {"moved": 0, "errors": ["rsync timed out"], "ok": False}

    job_id = runner.start('move-folder', work)

    job = wait_for_job_via_runner(runner, job_id)
    assert job['status'] == 'failed'
    assert "rsync timed out" in job['errors']


def test_job_result_ok_is_the_jobs_own_verdict(tmp_path):
    """An explicit "ok" is the job's verdict and wins over the any-error
    rollup: an import lists card-safety notices ("1 file you deselected was
    not copied") in its errors without anything having failed. The notices
    still fold into the job's error tally."""
    from jobs import JobRunner

    runner = JobRunner()

    def work(job):
        return {"copied": 5, "errors": ["Deselected files: 1 not copied"], "ok": True}

    job_id = runner.start('import-photos', work, pausable=False)

    job = wait_for_job_via_runner(runner, job_id)
    assert job['status'] == 'completed'
    assert "Deselected files: 1 not copied" in job['errors']


def test_job_recording_item_errors_is_failed_not_completed(tmp_path):
    """A work function that returns normally after recording per-item
    errors in job["errors"] ran to completion, but some items failed, so
    the job is 'failed'. The history row keeps the counts as the summary,
    with how many failed beside them and the first error in the details."""
    from db import Database
    from job_runner.outcome import attach_result_text
    from jobs import JobRunner

    db = Database(str(tmp_path / "test.db"))
    runner = JobRunner(db=db)

    def work(job):
        job["errors"].append("a.jpg: unreadable")
        job["errors"].append("b.jpg: unreadable")
        return {"moved": 3, "errors": [], "destination_folder_id": 1}

    job_id = runner.start('move-photos', work)
    job = wait_for_job_via_runner(runner, job_id, wait_for_history=True)
    assert job['status'] == 'failed'
    assert job['result']['moved'] == 3

    row = db.conn.execute(
        "SELECT status, error_count, summary, result FROM job_history WHERE id = ?",
        (job_id,),
    ).fetchone()
    assert row["status"] == "failed"
    assert row["error_count"] == 2
    assert row["summary"].startswith("3 photos moved")
    assert row["summary"].endswith("· 2 errors")

    live = runner.get(job_id)
    attach_result_text(live)
    assert live["summary"] == row["summary"]
    assert live["result_details"][0] == "a.jpg: unreadable"


def test_non_boolean_ok_is_not_a_verdict(tmp_path):
    """verify-models uses "ok" for the list of models that passed; that is
    not a verdict, so recorded errors still fail the job."""
    from jobs import JobRunner

    runner = JobRunner()

    def work(job):
        job["errors"].append("bioclip: failed verification")
        return {"verified": 2, "failed": ["bioclip"], "ok": ["timm"]}

    job_id = runner.start('verify-models', work)
    job = wait_for_job_via_runner(runner, job_id)
    assert job['status'] == 'failed'


def test_job_without_errors_stays_completed(tmp_path):
    from jobs import JobRunner

    runner = JobRunner()
    job_id = runner.start('test', lambda job: {"moved": 3}, pausable=False)
    job = wait_for_job_via_runner(runner, job_id)
    assert job['status'] == 'completed'


def test_job_result_without_ok_key_unaffected(tmp_path):
    """The ok/errors folding is opt-in: a result dict with no "ok" key keeps
    today's behavior (completed, runner-level error list untouched)."""
    from jobs import JobRunner

    runner = JobRunner()

    def work(job):
        return {"moved": 0, "errors": ["informational note"]}

    job_id = runner.start('test', work, pausable=False)

    job = wait_for_job_via_runner(runner, job_id)
    assert job['status'] == 'completed'
    assert job['errors'] == []


def test_job_result_ok_false_persists_failed_with_error_count(tmp_path):
    """End-to-end: an ok=False result is persisted to job_history with
    status='failed' and error_count reflecting the result errors."""
    from db import Database
    from jobs import JobRunner

    db = Database(str(tmp_path / "test.db"))
    runner = JobRunner(db=db)

    def work(job):
        return {
            "moved": 0,
            "errors": ["rsync timed out", "renameat: Operation timed out"],
            "ok": False,
            "summary": "Move failed — rsync timed out",
        }

    job_id = runner.start('move-folder', work)

    # The row exists as ``running`` from job start; wait for the final
    # write rather than for the row to appear.
    wait_for_job_via_runner(runner, job_id, wait_for_history=True)
    row = db.conn.execute(
        "SELECT status, error_count, summary FROM job_history WHERE id = ?",
        (job_id,),
    ).fetchone()
    assert row is not None
    assert row["status"] == "failed"
    assert row["error_count"] == 2, f"expected error_count=2, got {row['error_count']}"
    assert row["summary"] == "Move failed — rsync timed out"


def test_job_result_errors_total_reaches_persisted_error_count(tmp_path):
    """A work function may cap its ``errors`` list and report the full count
    in ``errors_total`` (the Lightroom importer does this at 50). The
    persisted ``error_count`` must reflect the total, not just the capped
    slice — otherwise the Jobs page would report exactly 50 errors for a
    run that actually had hundreds.
    """
    from db import Database
    from jobs import JobRunner

    db = Database(str(tmp_path / "test.db"))
    runner = JobRunner(db=db)

    def work(job):
        return {
            "imported": 0,
            "failed": 200,
            # Runner de-dupes on str(), so keep the sample entries unique.
            "errors": [f"file_{i}.jpg: boom" for i in range(50)],
            "errors_total": 200,
            "ok": False,
        }

    job_id = runner.start("import", work)
    wait_for_job_via_runner(runner, job_id, wait_for_history=True)
    row = db.conn.execute(
        "SELECT status, error_count FROM job_history WHERE id = ?",
        (job_id,),
    ).fetchone()
    assert row is not None
    assert row["status"] == "failed"
    assert row["error_count"] == 200, (
        f"expected error_count=200 (from errors_total), got {row['error_count']}"
    )


def test_checkpoint_persists_errors_total_not_capped_errors_length(tmp_path):
    """A live checkpoint of a bounded-sample run must persist the true
    ``errors_total`` as ``error_count``, not ``len(job['errors'])``. The
    final ``_persist_job`` already does this (see
    ``test_job_result_errors_total_reaches_persisted_error_count``); the
    checkpoint path mirrors the same accounting so an interrupted row the
    startup sweep bumps by +1 lands on the real total, not the capped
    sample. The release-local-originals and importer paths both cap at
    50 and would otherwise under-report ``error_count`` through every
    checkpoint until the final persist.
    """
    import json as _json

    from db import Database
    from jobs import JobRunner

    db = Database(str(tmp_path / "test.db"))
    runner = JobRunner(db=db)

    worker_published = threading.Event()
    release = threading.Event()

    def work(job):
        # Simulate a bounded-sample run mid-flight: ``job['errors']`` and
        # ``result['errors']`` carry the capped slice, ``result['failed']``
        # and ``errors_total`` carry the real count.
        for i in range(50):
            job["errors"].append(f"file_{i}.jpg: boom")
        job["result"] = {
            "failed": 200,
            "errors": list(job["errors"]),
            "errors_total": 200,
            "ok": False,
        }
        worker_published.set()
        release.wait(timeout=synchronization_timeout(5))
        return job["result"]

    job_id = runner.start("release-local-originals", work)
    try:
        assert worker_published.wait(timeout=synchronization_timeout(5))
        # Force a deterministic checkpoint while the row is still running.
        runner.checkpoint_live_jobs()
        row = db.conn.execute(
            "SELECT status, error_count, result FROM job_history WHERE id = ?",
            (job_id,),
        ).fetchone()
        assert row is not None
        assert row["status"] == "running"
        assert row["error_count"] == 200, (
            "checkpoint must persist errors_total, not the capped sample "
            f"length; got {row['error_count']}"
        )
        persisted_result = _json.loads(row["result"])
        assert persisted_result["errors_total"] == 200
        assert len(persisted_result["errors"]) == 50
    finally:
        release.set()
        wait_for_job_via_runner(runner, job_id, wait_for_history=True)

    final = db.conn.execute(
        "SELECT status, error_count FROM job_history WHERE id = ?",
        (job_id,),
    ).fetchone()
    assert final["status"] == "failed"
    assert final["error_count"] == 200


def test_snapshot_job_freezes_result_against_worker_mutation():
    """``_snapshot_job`` must return a snapshot whose ``result`` is a
    distinct top-level mapping from the live job's: a worker that keeps
    mutating ``job["result"]`` in place (e.g. the release-local-originals
    loop bumping ``failed`` / ``errors_total`` without holding ``_lock``)
    would otherwise let ``_write_checkpoints`` dump the result at one
    state and read ``_error_total`` from it at a later state. The row's
    ``error_count`` column would then disagree with ``errors_total`` in
    the serialized result, and the startup-sweep +1 compounds the
    mismatch on an interrupted row.
    """
    from job_runner.outcome import error_total
    from job_runner.views import snapshot_job

    live_result = {
        "failed": 50,
        "errors": [f"file_{i}.jpg: boom" for i in range(50)],
        "errors_total": 50,
        "ok": False,
    }
    job = {
        "id": "release-1",
        "type": "release-local-originals",
        "status": "running",
        "progress": {"current": 50, "total": 200},
        "steps": [],
        "errors": [f"file_{i}.jpg: boom" for i in range(50)],
        "result": live_result,
    }

    snap = snapshot_job(job)

    # The snapshot's result must be a distinct dict so later worker
    # mutations cannot bleed into subsequent reads by callers (checkpoint
    # writer, Jobs API).
    assert snap["result"] is not live_result
    snap_result_before = dict(snap["result"])

    # Simulate the worker racing another failure into the live dict
    # between the snapshot and whatever the caller does next.
    live_result["failed"] = 200
    live_result["errors_total"] = 200

    assert snap["result"] == snap_result_before
    assert snap["result"]["errors_total"] == 50
    # ``_error_total`` reading from the snapshot must agree with the
    # ``errors_total`` the same snapshot's result would serialize.
    assert error_total(snap) == snap["result"]["errors_total"] == 50


def test_snapshot_job_freezes_nested_result_sample_lists():
    """``_snapshot_job`` must also freeze the per-photo sample lists nested
    inside ``result`` (``errors``, ``kept_reasons``). Workers that append to
    them without holding ``_lock`` — the release-local-originals loop during
    the first 50 failures, before the ``errors_total`` cap branch kicks in —
    would otherwise let ``json.dumps(snap["result"])`` serialize a longer
    sample than ``snap["errors"]`` (the top-level copy taken a few lines up
    in the same method), so the checkpoint row's ``error_count`` column
    could under-report what the serialized ``result`` carries. ``_error_total``
    and the serialized result must therefore read a single immutable
    snapshot of the sample.
    """
    from job_runner.views import snapshot_job

    live_errors = ["file_0.jpg: boom"]
    live_kept = ["file_1.jpg: source busy"]
    live_result = {
        "failed": 1,
        "kept": 1,
        "errors": live_errors,
        "kept_reasons": live_kept,
        "ok": False,
    }
    job = {
        "id": "release-nested",
        "type": "release-local-originals",
        "status": "running",
        "progress": {"current": 2, "total": 100},
        "steps": [],
        "errors": ["file_0.jpg: boom"],
        "result": live_result,
    }

    snap = snapshot_job(job)

    # Simulate the worker appending more sample entries after the snapshot.
    live_errors.append("file_2.jpg: boom")
    live_kept.append("file_3.jpg: source busy")

    assert snap["result"]["errors"] == ["file_0.jpg: boom"]
    assert snap["result"]["kept_reasons"] == ["file_1.jpg: source busy"]
    assert snap["result"]["errors"] is not live_errors
    assert snap["result"]["kept_reasons"] is not live_kept


def test_release_appends_job_errors_before_result_errors():
    """The release-local-originals worker must append to ``job["errors"]``
    before ``result["errors"]`` during the first 50 failures (before the
    ``errors_total`` cap branch kicks in). ``_error_total(snap)`` reads from
    ``snap["errors"]`` while ``_write_checkpoints`` serializes
    ``snap["result"]``, so appending to the job-level list first keeps a
    snapshot caught between the two appends from under-reporting the
    serialized result's error count.
    """
    import re

    from web import job_launchers

    source = inspect.getsource(job_launchers)
    # The two appends must appear in a specific order inside the per-photo
    # failure branch; both tokens must be present and the ``job["errors"]``
    # append must come first.
    pattern = (
        r"len\(result\[\"errors\"\]\) < _MAX_ERROR_REASONS\s*:\s*\n"
        r"(?:[^\n]*\n)*?"
        r"\s*job\[\"errors\"\]\.append\(reason\)\s*\n"
        r"\s*result\[\"errors\"\]\.append\(reason\)"
    )
    assert re.search(pattern, source), (
        "release-local-originals worker must append to job['errors'] "
        "before result['errors']; see _snapshot_job's error-count "
        "contract."
    )


def test_failed_job_history_preserves_structured_result(tmp_path):
    """When a work function stashes a structured result on job['result']
    before raising, _persist_job must preserve that structure in history
    (merging the error into it) rather than replacing it with {"error": ...}.

    This is what lets the pipeline UI render per-stage details on a failed
    run — it reads result.result.stages and result.result.errors.
    """
    import json as _json

    from db import Database
    from jobs import JobRunner

    db = Database(str(tmp_path / "test.db"))
    runner = JobRunner(db=db)

    def failing_pipeline_like(job):
        # Simulate pipeline_job's behavior: build a result dict, attach it to
        # the job, and raise with the first error message.
        job['result'] = {
            "stages": {
                "scan": {"status": "completed", "count": 10},
                "model_loader": {"status": "failed"},
            },
            "errors": ["[model_loader] Fatal: model_path must not be empty"],
            "duration": 1.2,
        }
        job['errors'].append("[model_loader] Fatal: model_path must not be empty")
        raise RuntimeError("[model_loader] Fatal: model_path must not be empty")

    job_id = runner.start('pipeline', failing_pipeline_like)

    # Wait until _persist_job has flushed the row to SQLite. The prior
    # manual 5s poll raced Windows CI, where WAL contention pushed the
    # write past the deadline; wait_for_job_via_runner blocks on the
    # runner's own _persisted flag with a 30s default budget.
    wait_for_job_via_runner(runner, job_id, wait_for_history=True)
    row = db.conn.execute(
        "SELECT result, error_count FROM job_history WHERE id = ?", (job_id,)
    ).fetchone()
    assert row is not None

    stored = _json.loads(row["result"])
    # Structured result must survive — the stages dict is what the UI needs.
    assert "stages" in stored, f"expected stages in stored result, got: {stored}"
    assert stored["stages"]["model_loader"]["status"] == "failed"
    # The error must be merged in, not replacing the structure.
    assert stored.get("error") == "[model_loader] Fatal: model_path must not be empty"
    # Exactly one error entry (dedupe is working) → error_count == 1.
    assert row["error_count"] == 1, f"expected error_count=1, got {row['error_count']}"


def test_failed_job_history_falls_back_when_no_structured_result(tmp_path):
    """When work_fn raises without stashing a result, persist the minimal
    {"error": ...} payload as before — the fallback path still works."""
    import json as _json

    from db import Database
    from jobs import JobRunner

    db = Database(str(tmp_path / "test.db"))
    runner = JobRunner(db=db)

    def failing_work(job):
        raise RuntimeError("boom")

    job_id = runner.start('test', failing_work, pausable=False)

    # The row exists as ``running`` from job start; wait for the final
    # write rather than for the row to appear.
    wait_for_job_via_runner(runner, job_id, wait_for_history=True)
    row = db.conn.execute(
        "SELECT result FROM job_history WHERE id = ?", (job_id,)
    ).fetchone()
    assert row is not None
    stored = _json.loads(row["result"])
    assert stored == {"error": "boom"}


def test_job_runner_list_jobs():
    """JobRunner.list_jobs returns all jobs."""
    from jobs import JobRunner

    runner = JobRunner()

    def quick(job):
        return {'ok': True}

    runner.start('scan', quick)
    runner.start('thumbnails', quick)
    time.sleep(0.2)

    jobs = runner.list_jobs()
    assert len(jobs) >= 2


def test_start_singleton_returns_existing_when_active():
    """A second start_singleton for the same (type, key) while the first
    is running must NOT create a second worker — that is the whole point
    of the guard."""
    from jobs import JobRunner

    runner = JobRunner()
    release = threading.Event()
    workers = []

    def work(job):
        workers.append(job['id'])
        assert release.wait(timeout=synchronization_timeout(5)), "worker never released"
        return {'ok': True}

    first_id, first_joined, first_snap = runner.start_singleton(
        'download-x', work, singleton_key='k',
        config={'note': 'first'}, pausable=False,
    )
    assert first_joined is False
    assert first_snap is None

    second_id, second_joined, second_snap = runner.start_singleton(
        'download-x', work, singleton_key='k',
        config={'note': 'second-should-be-ignored'}, pausable=False,
    )
    assert second_joined is True
    assert second_id == first_id
    # The snapshot must reflect the ORIGINAL registration's config,
    # not the caller's — otherwise the artifact-identity check the
    # endpoint layers on top of this would see whichever caller ran
    # last and could not detect a mismatched join.
    assert second_snap['config'] == {'note': 'first'}

    release.set()
    wait_for_job_via_runner(runner, first_id)
    assert len(workers) == 1, (
        f"exactly one worker must run, got {len(workers)}"
    )


def test_start_singleton_starts_a_fresh_job_once_the_first_finishes():
    """The singleton is per-active-run, not forever: a completed job
    releases the slot so retry from Settings can start a new download."""
    from jobs import JobRunner

    runner = JobRunner()

    def quick(job):
        return {'ok': True}

    first_id, first_joined, _ = runner.start_singleton(
        'download-x', quick, singleton_key='k', pausable=False,
    )
    assert first_joined is False
    wait_for_job_via_runner(runner, first_id)

    second_id, second_joined, second_snap = runner.start_singleton(
        'download-x', quick, singleton_key='k', pausable=False,
    )
    assert second_joined is False, (
        "a completed job must not pin the singleton — otherwise Retry stays broken"
    )
    assert second_snap is None
    assert second_id != first_id
    wait_for_job_via_runner(runner, second_id)


def test_start_singleton_check_and_start_are_atomic_under_thread_pressure():
    """Fire many concurrent start_singleton calls at once and confirm only
    ONE worker was ever created. This is the specific race the earlier
    list_jobs()+start() pattern had: two callers could both see "no
    existing" and both start a worker."""
    from jobs import JobRunner

    runner = JobRunner()
    release = threading.Event()
    workers = []
    workers_lock = threading.Lock()

    def work(job):
        with workers_lock:
            workers.append(job['id'])
        assert release.wait(timeout=synchronization_timeout(10)), "worker never released"
        return {'ok': True}

    ids = []
    ids_lock = threading.Lock()
    barrier = threading.Barrier(16)

    def fire():
        barrier.wait()
        jid, _joined, _snap = runner.start_singleton(
            'download-x', work, singleton_key='k', pausable=False,
        )
        with ids_lock:
            ids.append(jid)

    threads = [threading.Thread(target=fire) for _ in range(16)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert len(set(ids)) == 1, (
        f"all callers must converge on one id, got {set(ids)}"
    )
    release.set()
    wait_for_job_via_runner(runner, ids[0])
    assert len(workers) == 1, (
        f"exactly one worker may run for a singleton, got {len(workers)}"
    )


def test_start_singleton_isolates_different_keys():
    """Two singletons with different keys must coexist — the guard is
    per-(type, key), not per-type. Otherwise unrelated singleton flows
    would starve each other."""
    from jobs import JobRunner

    runner = JobRunner()
    release = threading.Event()

    def hold(job):
        assert release.wait(timeout=synchronization_timeout(5))
        return {'ok': True}

    a_id, a_joined, _ = runner.start_singleton(
        'download-x', hold, singleton_key='alpha', pausable=False,
    )
    b_id, b_joined, _ = runner.start_singleton(
        'download-x', hold, singleton_key='beta', pausable=False,
    )
    assert a_joined is False
    assert b_joined is False
    assert a_id != b_id

    release.set()
    wait_for_job_via_runner(runner, a_id)
    wait_for_job_via_runner(runner, b_id)


def test_start_singleton_does_not_match_plain_start_jobs_without_a_key():
    """A regular start() call stores singleton_key=None; a start_singleton
    lookup for the SAME job_type with any real key must NOT match it —
    otherwise the guard would incorrectly join arbitrary jobs of the
    same type that were never opting into singleton behavior."""
    from jobs import JobRunner

    runner = JobRunner()
    release = threading.Event()

    def hold(job):
        assert release.wait(timeout=synchronization_timeout(5))
        return {'ok': True}

    plain_id = runner.start('download-x', hold, pausable=False)
    sing_id, joined, _ = runner.start_singleton(
        'download-x', hold, singleton_key='k', pausable=False,
    )
    assert joined is False, (
        "start_singleton must not join a plain start() job with key=None"
    )
    assert sing_id != plain_id

    release.set()
    wait_for_job_via_runner(runner, plain_id)
    wait_for_job_via_runner(runner, sing_id)


def test_job_progress_events():
    """Job progress updates are captured in the events queue."""
    from jobs import JobRunner

    runner = JobRunner()

    def work(job):
        job['progress']['total'] = 2
        for i in range(2):
            job['progress']['current'] = i + 1
            job['progress']['current_file'] = f'file_{i}.jpg'
            runner.push_event(job['id'], 'progress', dict(job['progress']))
            time.sleep(0.01)
        return {'done': True}

    job_id = runner.start('scan', work)

    wait_for_job_via_runner(runner, job_id)

    events = runner.get_events(job_id)
    assert len(events) >= 2
    assert events[0]['type'] == 'progress'


def test_log_broadcaster_captures_logs():
    """LogBroadcaster captures log records into a ring buffer."""
    from jobs import LogBroadcaster

    broadcaster = LogBroadcaster(buffer_size=50)
    broadcaster.install()

    logger = logging.getLogger('test.broadcaster')
    logger.setLevel(logging.DEBUG)
    logger.warning("test warning message")
    logger.info("test info message")

    recent = broadcaster.get_recent(10)
    assert len(recent) >= 2

    messages = [r['message'] for r in recent]
    assert 'test warning message' in messages
    assert 'test info message' in messages

    broadcaster.uninstall()


def test_log_broadcaster_subscriber():
    """LogBroadcaster pushes records to subscriber queues."""

    from jobs import LogBroadcaster

    broadcaster = LogBroadcaster(buffer_size=50)
    broadcaster.install()

    q = broadcaster.subscribe()

    logger = logging.getLogger('test.subscriber')
    logger.setLevel(logging.DEBUG)
    logger.info("subscriber test")

    # Should be in the queue
    try:
        record = q.get(timeout=1)
        assert record['message'] == 'subscriber test'
    finally:
        broadcaster.unsubscribe(q)
        broadcaster.uninstall()


def test_job_history_persistence(tmp_path):
    """JobRunner saves completed jobs to job_history table."""
    from db import Database
    from jobs import JobRunner

    db = Database(str(tmp_path / "test.db"))
    runner = JobRunner(db=db)

    def work(job):
        return {'photos': 42}

    job_id = runner.start('scan', work, config={'root': '/photos'})

    # wait_for_history=True blocks until the worker thread has flushed the
    # row to SQLite (job["_persisted"]). The previous fixed time.sleep(0.1)
    # was too short on slow Windows CI runners, where the worker thread had
    # not yet committed by the time db.conn read the row.
    wait_for_job_via_runner(runner, job_id, wait_for_history=True)

    rows = db.conn.execute("SELECT * FROM job_history WHERE id = ?", (job_id,)).fetchall()
    assert len(rows) == 1
    assert rows[0]['type'] == 'scan'
    assert rows[0]['status'] == 'completed'


def test_job_records_resource_wait_timing_in_snapshot_and_history(tmp_path):
    import resource_ledger
    from db import Database
    from jobs import JobRunner

    db = Database(str(tmp_path / "test.db"))
    workspace_id = db.catalog_key
    db.commit()
    db.verify_catalog_key(workspace_id)
    runner = JobRunner(db=db)
    ledger = resource_ledger.ResourceLedger(cpu_capacity=1)
    previous = resource_ledger._set_resource_ledger_for_tests(ledger)
    holder = ledger.acquire(resource_ledger.ResourceRequest(
        cpu=resource_ledger.CpuRequest(1, 1, 1),
    ))
    waiting = threading.Event()

    def work(_job):
        with ledger.acquire(
            resource_ledger.ResourceRequest(
                cpu=resource_ledger.CpuRequest(1, 1, 1),
            ),
            on_wait=lambda _request: waiting.set(),
        ):
            return {"ok": True}

    try:
        job_id = runner.start("test", work, workspace_id=workspace_id, pausable=False)
        active_job = wait_for_job(
            lambda: runner.get(job_id) if waiting.is_set() else None,
            terminal=("running",),
            description=f"job {job_id} resource wait",
        )
        assert active_job["resource_wait_count"] == 1
        assert active_job["resource_wait_seconds"] >= 0
        holder.release()
        job = wait_for_job_via_runner(
            runner, job_id, wait_for_history=True,
        )
    finally:
        holder.release()
        resource_ledger._set_resource_ledger_for_tests(previous)

    assert job["resource_wait_count"] == 1
    assert job["resource_wait_seconds"] >= 0
    row = db.conn.execute(
        "SELECT resource_wait_seconds, resource_wait_count "
        "FROM job_history WHERE id = ?",
        (job_id,),
    ).fetchone()
    assert row["resource_wait_count"] == 1
    assert row["resource_wait_seconds"] >= 0


def test_ephemeral_job_skips_history_persistence(tmp_path):
    """Ephemeral jobs run normally but never write a row to job_history."""
    from db import Database
    from jobs import JobRunner

    db = Database(str(tmp_path / "test.db"))
    runner = JobRunner(db=db)

    def work(job):
        return {"new_count": 7}

    job_id = runner.start("new_images_walk", work, visibility=JobVisibility(ephemeral=True))

    wait_for_job_via_runner(runner, job_id)
    time.sleep(0.1)

    job = runner.get(job_id)
    assert job["status"] == "completed"
    assert job["result"] == {"new_count": 7}

    rows = db.conn.execute(
        "SELECT * FROM job_history WHERE id = ?", (job_id,)
    ).fetchall()
    assert rows == [], "ephemeral jobs must not be persisted to job_history"


def test_jobs_count_for_badge_by_default():
    """Jobs opt into attention badges unless explicitly marked ambient."""
    from jobs import JobRunner

    runner = JobRunner()
    release = threading.Event()

    def work(job):
        release.wait(timeout=synchronization_timeout(2))

    job_id = runner.start("scan", work)
    try:
        job = runner.get(job_id)
        assert job["counts_for_badge"] is True
    finally:
        release.set()
        wait_for_job_via_runner(runner, job_id)


def test_job_can_opt_out_of_badge_counting():
    """Ambient jobs stay listed but do not contribute to app badges."""
    from jobs import JobRunner

    runner = JobRunner()
    release = threading.Event()

    def work(job):
        release.wait(timeout=synchronization_timeout(2))

    job_id = runner.start("new_images_walk", work, visibility=JobVisibility(counts_for_badge=False))
    try:
        job = runner.get(job_id)
        assert job["counts_for_badge"] is False
    finally:
        release.set()
        wait_for_job_via_runner(runner, job_id)


def test_ephemeral_failed_job_skips_history_persistence(tmp_path):
    """Ephemeral jobs that fail still must not be persisted."""
    from db import Database
    from jobs import JobRunner

    db = Database(str(tmp_path / "test.db"))
    runner = JobRunner(db=db)

    def work(job):
        raise RuntimeError("boom")

    job_id = runner.start("new_images_walk", work, visibility=JobVisibility(ephemeral=True))

    wait_for_job_via_runner(runner, job_id)
    time.sleep(0.1)

    rows = db.conn.execute(
        "SELECT * FROM job_history WHERE id = ?", (job_id,)
    ).fetchall()
    assert rows == []


def test_job_history_stores_tree_and_summary(tmp_path):
    """Job history persists tree JSON and summary string."""
    from db import Database
    from jobs import JobRunner

    db = Database(str(tmp_path / "test.db"))
    runner = JobRunner(db=db)

    cols = [row[1] for row in db.conn.execute("PRAGMA table_info(job_history)").fetchall()]
    assert "tree" in cols
    assert "summary" in cols


def test_job_steps_tracking(tmp_path):
    """Jobs can define and update execution steps."""

    from db import Database
    from jobs import JobRunner

    db = Database(str(tmp_path / "test.db"))
    runner = JobRunner(db=db)

    def work(job):
        runner.set_steps(job["id"], [
            {"id": "scan", "label": "Scan folders"},
            {"id": "index", "label": "Index photos"},
            {"id": "thumbs", "label": "Generate thumbnails"},
        ])
        runner.update_step(job["id"], "scan", status="running")
        runner.update_step(job["id"], "scan", status="completed", summary="142 folders")
        runner.update_step(job["id"], "index", status="running",
                           progress={"current": 50, "total": 100})
        return {"photos_indexed": 100}

    job_id = runner.start("scan", work, workspace_id=1)

    wait_for_job_via_runner(runner, job_id)

    j = runner.get(job_id)
    assert j["status"] == "completed"
    assert "steps" in j
    assert len(j["steps"]) == 3
    assert j["steps"][0]["status"] == "completed"
    assert j["steps"][0]["summary"] == "142 folders"
    assert j["steps"][1]["progress"]["current"] == 50
    assert j["steps"][2]["status"] == "pending"


def test_step_label_source_is_kept_and_persisted(tmp_path):
    """A step's label_source survives update_step and lands in job_history.

    Classify steps publish the label space they ran against here, and a
    finished run has to keep saying which species lists produced its
    predictions — not just which model did.
    """
    import json

    from db import Database
    from jobs import JobRunner

    db = Database(str(tmp_path / "test.db"))
    runner = JobRunner(db=db)

    def work(job):
        runner.set_steps(job["id"], [
            {"id": "classify:bioclip", "label": "Classify with BioCLIP-2.5"},
        ])
        runner.update_step(
            job["id"], "classify:bioclip", status="running",
            label_source="1,327 species from 2 lists: California, Washington",
        )
        runner.update_step(job["id"], "classify:bioclip", status="completed")
        return {}

    job_id = runner.start("classify", work, workspace_id=1)
    # wait_for_history=True blocks until the worker thread has flushed the
    # job_history row. Without it, ``wait_for_job_via_runner`` only waits
    # for terminal status — which precedes ``_persist_job``'s write of the
    # final tree — so this test can read a stale or null ``tree`` under
    # thread scheduling that flips the two.
    wait_for_job_via_runner(runner, job_id, wait_for_history=True)

    j = runner.get(job_id)
    assert j["steps"][0]["label_source"] == (
        "1,327 species from 2 lists: California, Washington"
    )

    row = db.conn.execute(
        "SELECT tree FROM job_history WHERE id = ?", (job_id,)
    ).fetchone()
    persisted = json.loads(row["tree"])
    assert persisted[0]["label_source"] == (
        "1,327 species from 2 lists: California, Washington"
    )


def test_live_photo_issues_survive_the_terminal_update_and_history(tmp_path):
    from db import Database
    from jobs import JobRunner
    from pipeline_stages.outcomes import PhotoIssues

    db = Database(str(tmp_path / "test.db"))
    runner = JobRunner(db=db)
    issues = PhotoIssues()
    for photo_id in range(1, 151):
        issues.record("unreadable", "Check the file.", photo_id, f"{photo_id}.jpg")

    def work(job):
        runner.set_steps(job["id"], [{"id": "extract_masks", "label": "Extract features"}])
        runner.update_step(job["id"], "extract_masks", status="running", error_count=150,
                           photo_issues=issues.snapshot())
        runner.update_step(job["id"], "extract_masks", status="failed", error="Could not read files.")
        return {}

    job_id = runner.start("pipeline", work, workspace_id=db.catalog_key)
    wait_for_job_via_runner(runner, job_id, wait_for_history=True)
    group = runner.get_history(db, limit=1)[0]["tree"][0]["photo_issues"][0]
    assert group["count"] == 150
    assert group["photo_ids"] == list(range(1, 101))
    assert group["filenames"] == ["1.jpg", "2.jpg", "3.jpg"]


def test_job_history_persists_steps_tree(tmp_path):
    """Completed jobs persist their step tree to job_history."""
    import json

    from db import Database
    from jobs import JobRunner

    db = Database(str(tmp_path / "test.db"))
    ws_id = db.catalog_key
    db.commit()
    db.verify_catalog_key(ws_id)
    runner = JobRunner(db=db)

    def work(job):
        runner.set_steps(job["id"], [
            {"id": "scan", "label": "Scan folders"},
            {"id": "index", "label": "Index photos"},
        ])
        runner.update_step(job["id"], "scan", status="running")
        runner.update_step(job["id"], "scan", status="completed", summary="50 folders")
        runner.update_step(job["id"], "index", status="running")
        runner.update_step(job["id"], "index", status="completed", summary="200 photos")
        return {"photos_indexed": 200}

    job_id = runner.start("scan", work, workspace_id=ws_id)

    # wait_for_history=True blocks until the worker thread has flushed the
    # job_history row; the previous fixed time.sleep(0.5) raced the worker
    # on slower Windows I/O and left get_history returning [].
    wait_for_job_via_runner(runner, job_id, wait_for_history=True)

    history = runner.get_history(db, limit=1)
    assert len(history) > 0
    row = history[0]
    assert row["tree"] is not None
    tree = json.loads(row["tree"]) if isinstance(row["tree"], str) else row["tree"]
    assert len(tree) == 2
    assert tree[0]["id"] == "scan"
    assert tree[0]["status"] == "completed"
    assert row["summary"] != ""


def test_job_history_prunes_to_100(tmp_path):
    """Job history prunes entries beyond 100 per workspace."""
    from db import Database
    from jobs import JobRunner

    db = Database(str(tmp_path / "test.db"))
    ws_id = db.catalog_key
    db.commit()
    db.verify_catalog_key(ws_id)
    runner = JobRunner(db=db)

    for i in range(101):
        db.conn.execute(
            """INSERT INTO job_history
               (id, type, status, started_at, finished_at, duration,
                result, error_count, config, workspace_id, tree, summary)
               VALUES (?, 'test', 'completed', ?, ?, 1.0, '{}', 0, '{}', ?, '[]', 'test')""",
            (f"test-{i}", f"2026-01-01T00:{i:02d}:00", f"2026-01-01T00:{i:02d}:01", ws_id),
        )
    db.conn.commit()

    def work(job):
        return {}

    # Pruning happens inside _persist_job (INSERT + retention DELETE), and
    # _persisted flips true only after both commit. A fixed sleep raced the
    # worker thread on slower Windows I/O; wait_for_history is the exact
    # sync point.
    job_id = runner.start("test", work, workspace_id=ws_id, pausable=False)
    wait_for_job_via_runner(runner, job_id, wait_for_history=True)

    count = db.conn.execute(
        "SELECT COUNT(*) FROM job_history WHERE workspace_id = ?", (ws_id,)
    ).fetchone()[0]
    assert count <= 100


def test_system_history_does_not_evict_user_jobs(tmp_path):
    """Vireo's own recurring checks keep a quota separate from the user's jobs."""
    from db import Database
    from jobs import JobLineage, JobRunner

    db = Database(str(tmp_path / "test.db"))
    ws_id = db.catalog_key
    db.commit()
    db.verify_catalog_key(ws_id)
    runner = JobRunner(db=db)
    for job_type in ("pipeline", "new_images_walk", "missing_originals_scan"):
        origin = "user" if job_type == "pipeline" else "system"
        for i in range(101):
            db.conn.execute(
                """INSERT INTO job_history
                   (id, type, status, started_at, workspace_id, origin)
                   VALUES (?, ?, 'completed', ?, ?, ?)""",
                (f"{job_type}-{i}", job_type, f"2026-01-01T00:00:{i:03d}", ws_id, origin),
            )
    db.conn.execute(
        """INSERT INTO job_history (id, type, status, started_at, workspace_id)
           VALUES ('queued-pipeline', 'pipeline', 'queued', '2025-01-01', ?)""",
        (ws_id,),
    )
    db.conn.commit()
    job_id = runner.start(
        "new_images_walk", lambda _: {}, workspace_id=ws_id,
        lineage=JobLineage.system("Regular check"),
    )
    wait_for_job_via_runner(runner, job_id, wait_for_history=True)
    counts = dict(db.conn.execute(
        """SELECT type, COUNT(*) FROM job_history
           WHERE workspace_id = ? AND status = 'completed' GROUP BY type""", (ws_id,),
    ).fetchall())
    assert counts["pipeline"] == 100
    assert counts.get("new_images_walk", 0) + counts.get("missing_originals_scan", 0) == 100
    assert db.conn.execute(
        "SELECT status FROM job_history WHERE id = 'queued-pipeline'",
    ).fetchone()[0] == "queued"
    assert db.conn.execute(
        "SELECT id FROM job_history WHERE id = ?", (job_id,),
    ).fetchone() is not None


def test_progress_events_include_steps(tmp_path):
    """Progress events include the steps array when steps are defined."""

    from db import Database
    from jobs import JobRunner

    db = Database(str(tmp_path / "test.db"))
    runner = JobRunner(db=db)

    def work(job):
        runner.set_steps(job["id"], [
            {"id": "step1", "label": "Step One"},
            {"id": "step2", "label": "Step Two"},
        ])
        runner.update_step(job["id"], "step1", status="running")
        runner.push_event(job["id"], "progress", {
            "phase": "Step One",
            "current": 5,
            "total": 10,
        })
        return {}

    job_id = runner.start("test", work, workspace_id=1, pausable=False)

    wait_for_job_via_runner(runner, job_id)

    events = runner.get_events(job_id)
    progress_events = [e for e in events if e["type"] == "progress"]
    assert len(progress_events) > 0
    last_progress = progress_events[-1]
    assert "steps" in last_progress["data"]
    assert len(last_progress["data"]["steps"]) == 2
    assert last_progress["data"]["steps"][0]["status"] == "running"


def test_push_event_mirrors_progress_onto_job(tmp_path):
    """push_event('progress', ...) merges fields onto job['progress'] so
    polling clients (which don't subscribe to SSE) see the latest phase
    and current_file."""
    import threading

    from db import Database
    from jobs import JobRunner

    db = Database(str(tmp_path / "test.db"))
    runner = JobRunner(db=db)

    gate = threading.Event()
    progress_ready = threading.Event()

    def work(job):
        runner.push_event(job["id"], "progress", {
            "phase": "Step 3/5: Computing embeddings",
            "current": 150,
            "total": 843,
            "current_file": "Computing label embeddings (150/843)...",
        })
        progress_ready.set()
        gate.wait(timeout=synchronization_timeout(2))
        return {}

    job_id = runner.start("test", work, workspace_id=1, pausable=False)

    try:
        # Observe the actual publication checkpoint before polling the mirrored
        # fields; worker startup/persistence can exceed two seconds on Windows.
        assert progress_ready.wait(synchronization_timeout(2)), "progress was never published"
        j = runner.get(job_id)
        assert j["progress"]["phase"] == "Step 3/5: Computing embeddings"
        assert j["progress"]["current"] == 150
        assert j["progress"]["total"] == 843
        assert j["progress"]["current_file"] == "Computing label embeddings (150/843)..."
        # 'steps' belongs only to the outbound payload, not stored progress.
        assert "steps" not in j["progress"]
    finally:
        gate.set()
        assert wait_for_job_via_runner(runner, job_id, wait_for_history=True)["status"] == "completed"
        db.close()


def _history_row(db, job_id):
    return db.conn.execute(
        "SELECT * FROM job_history WHERE id = ?", (job_id,),
    ).fetchone()


def test_running_job_has_history_row_and_checkpoint_records_work(tmp_path):
    """A live job gets a ``running`` row the moment it starts, and
    ``checkpoint_live_jobs`` writes its step tree, progress and elapsed
    time onto that row. This is what the startup sweep has to work with
    after a crash, so it must reflect what the job actually got done.
    """
    import json

    from db import Database
    from jobs import JobRunner

    db = Database(str(tmp_path / "test.db"))
    runner = JobRunner(db=db)
    started = threading.Event()
    release = threading.Event()

    def work(job):
        runner.set_steps(job["id"], [
            {"id": "scan", "label": "Scan"},
            {"id": "classify", "label": "Classify"},
        ])
        runner.update_step(job["id"], "scan", status="running")
        runner.update_step(
            job["id"], "scan", status="completed", summary="Scanned 120 files",
        )
        runner.update_step(
            job["id"], "classify", status="running",
            progress={"current": 40, "total": 120},
        )
        runner.push_event(job["id"], "progress", {
            "current": 40, "total": 120, "current_file": "IMG_0040.jpg",
        })
        started.set()
        release.wait(timeout=synchronization_timeout(5))
        return {"classified": 120}

    job_id = runner.start("pipeline", work, config={"root": "/photos"})
    assert started.wait(timeout=synchronization_timeout(5))

    row = _history_row(db, job_id)
    assert row is not None and row["status"] == "running", (
        "row must exist from job start, not only at completion"
    )

    assert runner.checkpoint_live_jobs() == 1
    row = _history_row(db, job_id)
    assert row["status"] == "running"
    tree = json.loads(row["tree"])
    assert [s["status"] for s in tree] == ["completed", "running"]
    assert tree[0]["summary"] == "Scanned 120 files"
    assert tree[1]["progress"] == {"current": 40, "total": 120}
    progress = json.loads(row["progress"])
    assert progress["current"] == 40 and progress["total"] == 120
    assert progress["current_file"] == "IMG_0040.jpg"
    assert progress["checkpoint_at"]
    assert row["duration"] is not None and row["duration"] >= 0
    assert row["summary"] == "Scanned 120 files"

    # A checkpointed-but-live row must not leak into history listings.
    assert all(h["id"] != job_id for h in runner.get_history(db, limit=10))

    release.set()
    wait_for_job_via_runner(runner, job_id, wait_for_history=True)
    row = _history_row(db, job_id)
    assert row["status"] == "completed"
    assert json.loads(row["result"]) == {"classified": 120}
    assert json.loads(row["progress"]) == runner.get(job_id)["progress"]

    # A late checkpoint racing the final write must not resurrect the row.
    snapshot = runner.get(job_id)
    snapshot["status"] = "running"
    assert runner._history.write_checkpoints([snapshot]) == 0
    assert _history_row(db, job_id)["status"] == "completed"
    assert runner.shutdown(timeout=5)


def test_checkpoint_persists_partial_result_until_the_real_result(tmp_path):
    """A worker's ``partial_result`` is what a crash must not lose: the
    checkpoint writes it as the row's result (rewriting it only when the
    worker publishes a new one), the startup sweep keeps it on the
    interrupted row, and it never rides along in API snapshots.
    """
    import json

    from db import Database
    from jobs import INTERRUPTED_BY_RESTART, JobRunner

    db_path = str(tmp_path / "test.db")
    db = Database(db_path)
    runner = JobRunner(db=db)
    published = threading.Event()
    republish = threading.Event()
    republished = threading.Event()
    release = threading.Event()

    def work(job):
        job["partial_result"] = {"photo_ids": [1, 2]}
        published.set()
        republish.wait(timeout=synchronization_timeout(5))
        job["partial_result"] = {"photo_ids": [1, 2, 3]}
        republished.set()
        release.wait(timeout=synchronization_timeout(5))
        return {"photo_ids": [1, 2, 3], "ok": True}

    job_id = runner.start("import", work)
    assert published.wait(timeout=synchronization_timeout(5))
    assert "partial_result" not in runner.get(job_id)
    assert all("partial_result" not in j for j in runner.list_jobs())

    assert runner.checkpoint_live_jobs() == 1
    row = _history_row(db, job_id)
    assert json.loads(row["result"]) == {"photo_ids": [1, 2]}

    # An unchanged partial is not rewritten; the row keeps the last copy.
    db.conn.execute(
        "UPDATE job_history SET result = '{\"marker\": 1}' WHERE id = ?",
        (job_id,),
    )
    db.conn.commit()
    assert runner.checkpoint_live_jobs() == 1
    assert json.loads(_history_row(db, job_id)["result"]) == {"marker": 1}

    republish.set()
    assert republished.wait(timeout=synchronization_timeout(5))
    assert runner.checkpoint_live_jobs() == 1
    assert json.loads(_history_row(db, job_id)["result"]) == {
        "photo_ids": [1, 2, 3],
    }

    # Simulate the crash: a fresh runner's startup sweep keeps the partial.
    second_db = Database(db_path)
    try:
        JobRunner(db=second_db)
        swept = json.loads(_history_row(second_db, job_id)["result"])
        assert swept["photo_ids"] == [1, 2, 3]
        assert swept["interrupted"] is True
        assert swept["error"] == INTERRUPTED_BY_RESTART
    finally:
        second_db.close()

    # (The first process "survives" in this test; its final write still
    # lands the real result over the checkpoint.)
    db.conn.execute(
        "UPDATE job_history SET status = 'running' WHERE id = ?", (job_id,),
    )
    db.conn.commit()
    release.set()
    wait_for_job_via_runner(runner, job_id, wait_for_history=True)
    assert json.loads(_history_row(db, job_id)["result"]) == {
        "photo_ids": [1, 2, 3], "ok": True,
    }
    assert runner.shutdown(timeout=5)


def test_checkpoint_snapshot_and_write_serialize_across_callers(tmp_path):
    """Codex PR #1842 P1 (r4117793982): the timer thread and a worker's
    synchronous flush both snapshot ``partial_result`` under ``_lock``
    and then release it before ``_write_checkpoints``. Without the whole
    snapshot+write serialized, an older snapshot's write can finish AFTER
    a newer snapshot's write and overwrite the row with stale
    ``photo_ids``. A crash inside that window leaves the interrupted
    row missing the latest cataloged photo ids, and Resume then skips
    their files without carrying them.
    """
    import json

    from db import Database
    from jobs import JobRunner

    db = Database(str(tmp_path / "test.db"))
    runner = JobRunner(db=db)
    started = threading.Event()
    release = threading.Event()

    def work(job):
        job["partial_result"] = {"photo_ids": [1]}
        started.set()
        release.wait(timeout=synchronization_timeout(5))
        return {"photo_ids": [1, 2], "ok": True}

    job_id = runner.start("import", work)
    assert started.wait(timeout=synchronization_timeout(5))

    # Simulate a slow, already-in-flight timer checkpoint by grabbing the
    # write lock ourselves; ``checkpoint_live_jobs`` from another thread
    # must not race ahead to snapshot or write while the earlier caller
    # still holds it.
    entered = threading.Event()
    result_holder = {}

    def concurrent_checkpoint():
        entered.set()
        result_holder["written"] = runner.checkpoint_live_jobs()

    with runner._checkpoints.write_lock:
        # The second caller starts trying to take the write lock while
        # the first (this thread) still holds it.
        t = threading.Thread(target=concurrent_checkpoint)
        t.start()
        assert entered.wait(timeout=synchronization_timeout(5))
        # Give the thread a chance to reach the lock acquisition; if it
        # blocks correctly it stays parked past this sleep.
        time.sleep(0.05)
        assert t.is_alive(), (
            "second checkpoint_live_jobs must block on the write lock"
        )
        # A fresh scope publishes AFTER the second caller was already
        # queued: with the serialization fix, its snapshot happens only
        # after we release the lock, so it captures the new scope. Set
        # the job's live entry directly to avoid touching the worker.
        with runner._lock:
            runner._jobs[job_id]["partial_result"] = {"photo_ids": [1, 2, 3]}
    t.join(timeout=synchronization_timeout(5))
    assert not t.is_alive()

    # The second (only) checkpoint saw the newer scope and persisted it.
    assert result_holder["written"] == 1
    assert json.loads(_history_row(db, job_id)["result"]) == {
        "photo_ids": [1, 2, 3],
    }

    release.set()
    wait_for_job_via_runner(runner, job_id, wait_for_history=True)
    assert runner.shutdown(timeout=5)


def test_flush_partial_result_is_on_the_row_before_it_returns(tmp_path):
    import json

    from db import Database
    from jobs import JobRunner

    db = Database(str(tmp_path / "test.db"))
    runner = JobRunner(db=db)
    flushed = []

    def work(job):
        job["partial_result"] = {"landed_files": {"/a/1.jpg": [1, 2]}}
        flushed.append(runner.flush_partial_result(job))
        flushed.append(json.loads(_history_row(db, job["id"])["result"]))
        return {"ok": True}

    job_id = runner.start("import", work)
    wait_for_job_via_runner(runner, job_id, wait_for_history=True)
    assert flushed == [True, {"landed_files": {"/a/1.jpg": [1, 2]}}]
    # Without history there is nothing to wait for.
    assert JobRunner().flush_partial_result({"partial_result": {}}) is True
    assert runner.shutdown(timeout=5)


def test_flush_partial_result_honors_cancel_check_between_attempts(tmp_path):
    """When SQLite stays write-locked, a Stop pressed by the worker must not
    have to wait through the whole retry window; the cancel_check callback
    returns False on the next attempt."""
    from db import Database
    from jobs import JobRunner

    db = Database(str(tmp_path / "test.db"))
    runner = JobRunner(db=db)

    # Simulate a checkpoint that never lands: partial is set but the
    # internal checkpointed_partial is never updated.
    checkpoint_calls = []

    def stuck_checkpoint():
        checkpoint_calls.append(True)
        return 0

    runner.checkpoint_live_jobs = stuck_checkpoint
    calls = {"n": 0}

    def cancel_after_two():
        calls["n"] += 1
        return calls["n"] > 2

    job = {"id": "x", "partial_result": {"a": 1}}
    assert runner.flush_partial_result(job, cancel_check=cancel_after_two) is False
    # Cancel_check was polled once per attempt; the third poll ended the wait.
    assert calls["n"] == 3
    assert len(checkpoint_calls) == 2
    assert runner.shutdown(timeout=5)


def test_ephemeral_job_is_never_checkpointed(tmp_path):
    from db import Database
    from jobs import JobRunner

    db = Database(str(tmp_path / "test.db"))
    runner = JobRunner(db=db)
    release = threading.Event()
    started = threading.Event()

    def work(job):
        started.set()
        release.wait(timeout=synchronization_timeout(5))
        return {}

    job_id = runner.start("walk", work, visibility=JobVisibility(ephemeral=True), pausable=False)
    assert started.wait(timeout=synchronization_timeout(5))
    assert runner.checkpoint_live_jobs() == 0
    assert _history_row(db, job_id) is None
    release.set()
    wait_for_job_via_runner(runner, job_id, wait_for_history=True)
    assert _history_row(db, job_id) is None


def test_checkpoint_thread_runs_on_timer_and_exits_when_idle(tmp_path, monkeypatch):
    import json

    import job_runner.checkpoints as checkpoints_module
    from db import Database
    from jobs import JobRunner

    monkeypatch.setattr(checkpoints_module, "CHECKPOINT_INTERVAL_SECS", 0.05)
    db = Database(str(tmp_path / "test.db"))
    runner = JobRunner(db=db)
    assert runner._checkpoints.thread is None
    release = threading.Event()

    def work(job):
        runner.push_event(job["id"], "progress", {"current": 7, "total": 9})
        release.wait(timeout=synchronization_timeout(5))
        return {}

    job_id = runner.start("scan", work)
    deadline = time.time() + 5
    while time.time() < deadline:
        row = _history_row(db, job_id)
        # The first tick can land before the worker pushed progress;
        # keep polling until a checkpoint carries the pushed count.
        if row is not None and row["progress"] and (
            json.loads(row["progress"]).get("current") == 7
        ):
            break
        time.sleep(0.02)
    else:
        pytest.fail("checkpoint thread never wrote progress")
    thread = runner._checkpoints.thread
    assert thread is not None and thread.is_alive()

    release.set()
    wait_for_job_via_runner(runner, job_id, wait_for_history=True)
    deadline = time.time() + 5
    while runner._checkpoints.thread is not None and time.time() < deadline:
        time.sleep(0.02)
    assert runner._checkpoints.thread is None, (
        "checkpoint thread should exit once no persisted job is live"
    )


def test_startup_sweep_keeps_checkpointed_work_on_interrupted_rows(tmp_path):
    """Rows the restart orphaned must say what got done, not just that
    they were interrupted: completed steps keep their summaries, the
    running step is failed with the interruption as its error, the
    checkpoint time becomes finished_at / result.last_progress_at, and
    the one-line summary counts the finished work.
    """
    import json

    from db import Database
    from jobs import INTERRUPTED_BY_RESTART, JobRunner

    db_path = str(tmp_path / "test.db")
    first_db = Database(db_path)
    JobRunner(db=first_db)  # ensures schema
    tree = [
        {"id": "scan", "label": "Scan", "status": "completed",
         "summary": "Scanned 120 files", "error": None, "error_count": 0,
         "progress": {"current": 120, "total": 120}},
        {"id": "classify", "label": "Classify", "status": "running",
         "summary": None, "error": None, "error_count": 0,
         "progress": {"current": 40, "total": 120}},
        {"id": "embed", "label": "Embed", "status": "pending",
         "summary": None, "error": None, "error_count": 0,
         "progress": {"current": 0, "total": 0}},
    ]
    first_db.conn.execute(
        "INSERT INTO job_history (id, type, status, started_at, duration, "
        " error_count, tree, progress, result, workspace_id) "
        "VALUES ('pipeline-crashed', 'pipeline', 'running', "
        " '2026-09-08T10:00:00', 95.5, 0, ?, ?, NULL, 1)",
        (
            json.dumps(tree),
            json.dumps({
                "current": 40, "total": 120, "current_file": "IMG_0040.jpg",
                "checkpoint_at": "2026-09-08T10:01:35",
            }),
        ),
    )
    first_db.conn.execute(
        "INSERT INTO job_history (id, type, status, started_at, error_count, "
        " progress, workspace_id) "
        "VALUES ('scan-crashed', 'scan', 'running', '2026-09-08T10:00:00', 0, "
        " ?, 1)",
        (json.dumps({"current": 1234, "total": 5000,
                     "checkpoint_at": "2026-09-08T10:02:00"}),),
    )
    first_db.conn.execute(
        "INSERT INTO job_history (id, type, status, started_at, error_count, "
        " workspace_id) "
        "VALUES ('scan-blind', 'scan', 'running', '2026-09-08T10:00:00', 0, 1)"
    )
    first_db.conn.execute(
        "INSERT INTO job_history (id, type, status, started_at, error_count, "
        " workspace_id) "
        "VALUES ('pipeline-queued', 'pipeline', 'queued', "
        " '2026-09-08T10:00:00', 0, 1)"
    )
    first_db.conn.commit()
    first_db.close()

    db = Database(db_path)
    try:
        runner = JobRunner(db=db)
        rows = {
            r["id"]: dict(r) for r in db.conn.execute(
                "SELECT * FROM job_history"
            )
        }
        assert {r["status"] for r in rows.values()} == {"failed"}

        crashed = rows["pipeline-crashed"]
        result = json.loads(crashed["result"])
        assert result["error"] == INTERRUPTED_BY_RESTART
        assert result["interrupted"] is True
        assert result["last_progress_at"] == "2026-09-08T10:01:35"
        assert crashed["finished_at"] == "2026-09-08T10:01:35"
        assert crashed["duration"] == 95.5
        assert crashed["error_count"] == 1
        swept_tree = json.loads(crashed["tree"])
        assert swept_tree[0]["status"] == "completed"
        assert swept_tree[0]["summary"] == "Scanned 120 files"
        assert swept_tree[1]["status"] == "failed"
        assert swept_tree[1]["error"] == INTERRUPTED_BY_RESTART
        assert swept_tree[1]["progress"] == {"current": 40, "total": 120}
        assert swept_tree[2]["status"] == "pending"
        assert crashed["summary"] == (
            f"{INTERRUPTED_BY_RESTART} after 1 of 3 steps"
        )
        progress = json.loads(crashed["progress"])
        assert progress["current"] == 40
        assert "checkpoint_at" not in progress

        scan = rows["scan-crashed"]
        assert scan["summary"] == f"{INTERRUPTED_BY_RESTART} at 1,234 of 5,000"
        assert scan["finished_at"] == "2026-09-08T10:02:00"

        blind = rows["scan-blind"]
        assert blind["summary"] == INTERRUPTED_BY_RESTART
        assert json.loads(blind["result"])["last_progress_at"] is None
        assert blind["finished_at"] > "2026-09-08T10:02:00"

        queued = rows["pipeline-queued"]
        assert queued["summary"] == f"{INTERRUPTED_BY_RESTART} before it started"
        assert queued["tree"] is None
        # ``never_started`` distinguishes a queued row the sweep failed
        # from one that actually began work: _chained_job_exists filters
        # on it so a parent import whose chained pipeline never picked
        # up a slot can still resume its processing.
        assert json.loads(queued["result"])["never_started"] is True
        # Running rows must not carry the marker: the sweep cannot tell
        # a job that started but hadn't checkpointed apart from a queued
        # one by result contents alone, and treating a running-swept row
        # as "never_started" would silently allow a duplicate processing
        # run.
        assert "never_started" not in json.loads(rows["pipeline-crashed"]["result"])
        assert "never_started" not in json.loads(rows["scan-blind"]["result"])

        # The history API hands the parsed progress and tree to the page.
        db.verify_catalog_key(1)
        history = {h["id"]: h for h in runner.get_history(db, limit=10)}
        assert history["pipeline-crashed"]["progress"]["current"] == 40
        assert history["pipeline-crashed"]["tree"][0]["status"] == "completed"
        assert history["pipeline-crashed"]["result"]["interrupted"] is True
    finally:
        db.close()


def test_catalog_independent_job_types_do_not_block_local_transitions():
    """Model/label/embedding work must not hold Work Locally hostage.

    The block exists so a stage/sync/discard cannot rebase ``folders.path``
    underneath a job carrying pre-rebase paths. A label-embedding precompute
    reads a labels file and writes the embedding cache under ``~/.vireo``, so
    the hazard does not apply and the user should not have to cancel it.
    """
    from jobs import JobRunner, job_type_blocks_local_transitions

    assert job_type_blocks_local_transitions("scan") is True
    assert job_type_blocks_local_transitions("precompute-embeddings") is False

    runner = JobRunner()
    try:
        free = runner.start("precompute-embeddings", lambda job: None, workspace_id=1)
        held = runner.start("scan", lambda job: None, workspace_id=1)
        wait_for_job_via_runner(runner, free)
        wait_for_job_via_runner(runner, held)
        assert runner.get(free)["blocks_local_transitions"] is False
        assert runner.get(held)["blocks_local_transitions"] is True
    finally:
        runner.shutdown()


def test_explicit_blocking_flag_overrides_the_job_type_policy():
    """Dynamic job types (``download-sam2``) still opt out at the call site."""
    from jobs import JobRunner

    runner = JobRunner()
    try:
        dynamic = runner.start(
            "download-sam2", lambda job: None, workspace_id=1,
            blocks_local_transitions=False, pausable=False,
        )
        forced = runner.start(
            "verify-models", lambda job: None, workspace_id=1,
            blocks_local_transitions=True,
        )
        singleton, _, _ = runner.start_singleton(
            "download-megadetector", lambda job: None,
            singleton_key="megadetector-download", workspace_id=1,
        )
        for job_id in (dynamic, forced, singleton):
            wait_for_job_via_runner(runner, job_id)
        assert runner.get(dynamic)["blocks_local_transitions"] is False
        assert runner.get(forced)["blocks_local_transitions"] is True
        assert runner.get(singleton)["blocks_local_transitions"] is False
    finally:
        runner.shutdown()


def test_structured_errors_keep_distinct_photo_identity(tmp_path):
    from db import Database
    from jobs import JobRunner

    with Database(str(tmp_path / "catalog.db")) as db:
        runner = JobRunner(db)
        errors = [
            {"photo_id": 1, "filename": "bird.jpg", "error": "export failed"},
            {"photo_id": 2, "filename": "bird.jpg", "error": "export failed"},
        ]
        job_id = runner.start("inat-export", lambda job: {"ok": False, "errors": errors})
        job = wait_for_job_via_runner(runner, job_id, wait_for_history=True)
        assert len(job["errors"]) == 2
        assert "bird.jpg: export failed (photo 1)" in job["result_details"]
        assert "bird.jpg: export failed (photo 2)" in job["result_details"]
        assert job["result"]["errors"] == errors
        row = db.conn.execute("SELECT error_count FROM job_history WHERE id=?", (job_id,)).fetchone()
        assert row["error_count"] == 2
        assert runner.shutdown()



def test_admission_guard_blocks_terminal_transition_and_allows_registration():
    from jobs import JobRunner

    runner = JobRunner()
    release = threading.Event()
    returning = threading.Event()

    def work(job):
        assert release.wait(synchronization_timeout(5))
        returning.set()
        return {"ok": True}

    job_id = runner.start("import", work)
    try:
        with runner.admission_guard():
            release.set()
            assert returning.wait(synchronization_timeout(5))
            # Even after the work returns, terminal publication uses this lock.
            assert runner.get(job_id)["status"] == "running"
            other_id = runner.start("import", lambda job: {"ok": True})
            assert {j["id"] for j in runner.list_jobs()} >= {job_id, other_id}
        assert wait_for_job_via_runner(runner, job_id)["status"] == "completed"
        assert wait_for_job_via_runner(runner, other_id)["status"] == "completed"
    finally:
        release.set()
        assert runner.shutdown(timeout=5)


def test_log_severity_history_survives_routine_messages():
    import logging

    from jobs import LogBroadcaster

    broadcaster = LogBroadcaster(buffer_size=2)
    for level in [logging.ERROR, logging.CRITICAL, logging.WARNING, logging.INFO, logging.INFO]:
        broadcaster.emit(logging.LogRecord("test", level, "", 0, "photo", (), None))
    assert [r["level"] for r in broadcaster.recent_with_issues(2)] == [
        "ERROR", "CRITICAL", "WARNING", "INFO", "INFO",
    ]
    assert [r["level"] for r in broadcaster.get_recent()] == ["INFO", "INFO"]
    assert [r["level"] for r in broadcaster.get_recent(minimum=logging.WARNING)] == ["CRITICAL", "WARNING"]
    assert [r["level"] for r in broadcaster.get_recent(minimum=logging.ERROR)] == ["ERROR", "CRITICAL"]
