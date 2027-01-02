"""One queue across ordinary jobs, singletons and pipelines."""

import threading

import pytest
from db import Database
from jobs import JobLineage, JobRunner
from testing.waits import synchronization_timeout
from wait import wait_for_job_via_runner
from web.update_resume import resume_plan


@pytest.fixture
def held(tmp_path):
    with Database(str(tmp_path / "jobs.db")) as db:
        runner = JobRunner(db=db)
        runner.hold_requested = lambda: True
        try:
            yield runner, db
        finally:
            assert runner.shutdown()


def test_queue_across_types_preserves_singleton_and_process_slot_rules(held):
    runner, db = held
    ws = db.catalog_key
    order = []

    def work(job):
        order.append(job["type"])
        return {"ok": True}

    first = runner.start("scan", work, workspace_id=ws)
    second = runner.enqueue_pipeline(work, workspace_id=ws)
    third, joined, _ = runner.start_singleton("audit", work, workspace_id=ws, singleton_key="test")
    assert not joined
    joined_id, joined, existing = runner.start_singleton("audit", work, workspace_id=ws, singleton_key="test")
    assert joined and joined_id == third and existing["status"] == "queued"
    assert len(runner.list_jobs()) == 3
    assert not runner.sleep_blocker.active
    assert not runner.run_next(second)
    for job_id in (first, second, third):
        row = db.job_history.get(job_id)
        job = runner.get(job_id)
        assert row["status"] == job["status"] == "queued"
        assert row["type"] == job["type"]
        assert resume_plan(job, ws) is None
    runner.change_queue(second, first, ws)
    runner.change_queue(third, second, ws)
    with pytest.raises(ValueError, match="each other"):
        runner.change_queue(first, third, ws)
    with pytest.raises(ValueError, match="each other"):
        runner.change_queue(first, first, ws)
    assert order == []
    runner.change_queue(first, None, ws)
    assert wait_for_job_via_runner(runner, third, wait_for_history=True)["status"] == "completed"
    assert order == ["scan", "pipeline", "audit"]
    with pytest.raises(ValueError, match="no longer"):
        runner.change_queue(third, "hold", ws)


@pytest.mark.parametrize("pipeline", [True, False])
def test_canceled_job_blocks_dependents_until_explicit_change(held, pipeline):
    runner, db = held
    ws = db.catalog_key
    called = []
    start = runner.enqueue_pipeline if pipeline else lambda work, **kw: runner.start("scan", work, **kw)
    parent = start(lambda job: called.append("parent"), workspace_id=ws)
    child = runner.start("audit", lambda job: called.append("child"), workspace_id=ws)
    runner.change_queue(child, parent, ws)
    assert runner.cancel_job(parent, expected_status="queued")
    assert runner.get(parent)["result"]["never_started"]
    assert db.job_history.get(parent)["status"] == "cancelled"
    assert "canceled" in runner.get(child)["queue_gate"]["blocked"]
    runner.change_queue(child, "hold", ws)
    assert not called
    runner.change_queue(child, None, ws)
    wait_for_job_via_runner(runner, child)
    assert called == ["child"]


def test_siblings_only_released_by_clean_success_in_same_library(held):
    runner, db = held
    ws = db.catalog_key
    called = []
    parent = runner.start("audit", lambda job: {"ok": False}, workspace_id=ws)
    other = runner.start("scan", lambda job: None, workspace_id=ws)
    jobs = [runner.start("scan", lambda job: called.append(job["id"]), workspace_id=ws) for _ in range(3)]
    for job_id in jobs:
        with pytest.raises(ValueError, match="library"):
            runner.change_queue(job_id, other, ws + 1)
        runner.change_queue(job_id, parent, ws)
    runner.change_queue(parent, None, ws)
    wait_for_job_via_runner(runner, parent, wait_for_history=True)
    assert not called
    assert all(runner.get(key)["queue_gate"]["blocked"] for key in jobs)
    replacement = runner.start("scan", lambda job: {}, workspace_id=ws)
    for job_id in jobs:
        runner.change_queue(job_id, replacement, ws)
    runner.change_queue(replacement, None, ws)
    for job_id in jobs:
        wait_for_job_via_runner(runner, job_id)
    assert sorted(called) == sorted(jobs)
    assert runner.cancel_queued_jobs(ws + 1) == []
    assert db.job_history.get(other)["status"] == "queued"
    assert runner.shutdown()
    assert db.job_history.get(other)["status"] == "cancelled"
    assert runner.get(other)["status"] == "cancelled"


def test_hold_does_not_trap_system_tasks_or_automatic_follow_ups(held):
    runner, db = held
    ws = db.catalog_key
    system = runner.start("scan", lambda job: {}, workspace_id=ws, lineage=JobLineage.system("Maintenance"))
    assert wait_for_job_via_runner(runner, system)["status"] == "completed"
    parent = runner.start("scan", lambda job: {}, workspace_id=ws)
    following = runner.enqueue_pipeline(lambda job: {}, workspace_id=ws, lineage=JobLineage.following(parent))
    assert wait_for_job_via_runner(runner, following)["status"] == "completed"
    assert runner.get(parent)["status"] == "queued"


def test_job_controls_reject_bad_requests_and_wait_for_the_right_job(app_and_db, tmp_path):
    app, db = app_and_db
    runner, client = app._job_runner, app.test_client()
    release = threading.Event()

    def work(job):
        assert release.wait(synchronization_timeout(15))

    parent = runner.start("audit", work, workspace_id=db.catalog_key)
    scan = tmp_path / "photos"
    scan.mkdir()
    try:
        response = client.post("/api/jobs/scan", json={"root": str(scan)}, headers={"X-Vireo-Queue": "hold"})
        assert response.status_code == 200, response.json
        job_id = response.json["job_id"]
        url = f"/api/jobs/{job_id}/queue"
        assert runner.get(job_id)["status"] == "queued"
        for body in ({}, [], {"after": False}, {"after": ""}):
            assert client.post(url, json=body).status_code == 400
        assert client.post(url, json={"after": "missing"}).status_code == 409
        assert client.post(url, json={"after": parent}).status_code == 200
        assert runner.get(job_id)["queue_gate"]["after"] == parent
    finally:
        release.set()
    assert wait_for_job_via_runner(runner, job_id)["status"] == "completed"

def test_cross_library_dependency_is_rejected_even_when_both_jobs_exist():
    runner = JobRunner()
    runner.hold_requested = lambda: True
    try:
        first = runner.start("scan", lambda job: {}, workspace_id=1)
        other = runner.start("scan", lambda job: {}, workspace_id=2)
        with pytest.raises(ValueError, match="library"):
            runner.change_queue(first, other, 1)
        assert runner.get(first)["queue_gate"]["after"] is None
    finally:
        assert runner.shutdown()


def test_all_launch_paths_accept_a_direct_prerequisite_without_hold_mode(held):
    runner, db = held
    ws = db.catalog_key
    parent = runner.start("scan", lambda job: {}, workspace_id=ws)
    runner.hold_requested = lambda: False
    order = []

    def work(job):
        order.append(job["type"])
        return {"ok": True}

    audit = runner.start("audit", work, workspace_id=ws, after_job=parent)
    process = runner.enqueue_pipeline(work, workspace_id=ws, after_job=audit)
    last, _, _ = runner.start_singleton("representatives", work, workspace_id=ws,
                                        singleton_key=ws, after_job=process)
    assert not order
    assert all(runner.get(key)["status"] == "queued" for key in (parent, audit, process, last))
    runner.change_queue(parent, None, ws)
    wait_for_job_via_runner(runner, last, wait_for_history=True)
    assert order == ["audit", "pipeline", "representatives"]


def test_failed_queue_write_releases_singleton_and_path_reservation(held, monkeypatch):
    import sqlite3

    runner, db = held
    ws = db.catalog_key

    def fail(*args, **kwargs):
        raise sqlite3.OperationalError("locked")

    with monkeypatch.context() as patch:
        patch.setattr(runner._history, "insert_queued_row", fail)
        with pytest.raises(sqlite3.OperationalError, match="locked"):
            runner.start_singleton("audit", lambda job: {}, workspace_id=ws, singleton_key=ws)
    assert runner.list_jobs() == []
    with runner.workspace_mutation(ws, exclusive=True):
        pass
    _, joined, _ = runner.start_singleton("audit", lambda job: {}, workspace_id=ws, singleton_key=ws)
    assert not joined


def test_incomplete_completion_keeps_children_blocked(held):
    runner, db = held
    ws = db.catalog_key
    calls = []
    parent = runner.start("scan", lambda job: {"ok": True, "errors_total": 1}, workspace_id=ws)
    child = runner.enqueue_pipeline(lambda job: calls.append("pipeline"), workspace_id=ws, after_job=parent)
    runner.change_queue(parent, None, ws)
    assert wait_for_job_via_runner(runner, parent, wait_for_history=True)["status"] == "completed"
    assert runner.get(child)["queue_gate"]["blocked"]
    assert not calls
