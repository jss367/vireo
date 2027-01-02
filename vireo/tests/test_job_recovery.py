"""Job history can only start work for which it retained a complete launch."""

import json
import threading

import pytest
from job_runner.history import JobHistory
from job_runner.work_control import JobCancelled, repeat_on_pause
from job_type_names import JOB_TYPE_NAMES
from testing.waits import synchronization_timeout
from wait import wait_for_job_via_client
from web import job_recovery as recovery


def test_every_job_declares_one_recovery_policy(app_and_db):
    groups = [set(recovery.LAUNCHES), recovery.SPECIAL, recovery.IMPORTS, recovery.MANAGED, recovery.REVIEW_AGAIN]
    assert set.union(*groups) == set(JOB_TYPE_NAMES)
    assert sum(map(len, groups)) == len(JOB_TYPE_NAMES)
    app, _ = app_and_db
    routes = {rule.rule for rule in app.url_map.iter_rules() if "POST" in rule.methods}
    assert not {path for path, _ in recovery.LAUNCHES.values()} - routes


def seed(db, kind, config, status="failed", origin="user"):
    db.conn.execute(
        "INSERT INTO job_history (id, type, status, config, workspace_id, origin, started_at) "
        "VALUES ('prior', ?, ?, ?, ?, ?, '2026-01-01')",
        (kind, status, json.dumps(config), db.catalog_key, origin),
    )
    db.commit()


def test_interruption_reuses_scope_and_deduplicates_even_after_completion(app_and_db, monkeypatch):
    import web.job_launchers as launchers

    app, db = app_and_db
    calls = []

    def warm(job, media, **options):
        calls.append(options["photo_ids"])
        return {"ok": True}

    monkeypatch.setattr(launchers, "warm_previews", warm)
    seed(db, "previews", {"photo_ids": [1, 2], "collection_id": None}, status="running")
    JobHistory().startup_sweep(db)
    client = app.test_client()
    row = client.get("/api/jobs/history").json[0]
    assert row["result"]["interrupted"] is True
    assert row["recovery"] == {"restart": True, "resume": True}
    response = client.post("/api/jobs/prior/restart", json={"photo_ids": [3], "path": "/api/jobs/batch-delete"})
    assert response.status_code == 200, response.json
    child = response.json["job_id"]
    job = wait_for_job_via_client(client, child, wait_for_history=True)
    assert job["parent_job_id"] == "prior"
    assert job["status"] == "completed"
    assert client.post("/api/jobs/prior/restart").json == {"joined": True, "job_id": child}
    assert client.get("/api/jobs/prior").json["recovery"] == {"child": child}
    assert calls == [[1, 2]]


@pytest.mark.parametrize(("kind", "config"), [
    ("move-photos", {"photo_ids": [1], "destination": "/tmp"}),
    ("inat-submit", {}), ("batch-delete", {}), ("capture-time", {}), ("unknown", {}),
    ("pipeline", {"collection_id": 1}), ("previews", {"collection_id": None}),
    ("regroup", {}), ("classify", {"collection_id": 1}), ("import", {}),
])
def test_refuse_unsafe_and_incomplete_history(app_and_db, kind, config):
    app, db = app_and_db
    seed(db, kind, config)
    client = app.test_client()
    assert client.post("/api/jobs/prior/restart", json={}).status_code == 409
    assert not db.job_history.followers("prior", kind)


def test_only_whole_species_reviews_offer_resume(app_and_db):
    app, db = app_and_db
    seed(db, "representatives", {"species": None, "photos": None}, status="cancelled")
    client = app.test_client()
    row = client.get("/api/jobs/prior").json
    assert row["recovery"] == {"restart": True, "resume": True}
    row["config"]["species"] = "Northern Shoveler"
    assert not recovery.launch_for(row, db.catalog_key).incremental
    row["config"].update(species=None, photos=24)
    assert recovery.launch_for(row, db.catalog_key) is None
    child = client.post("/api/jobs/prior/restart", json={}).json["job_id"]
    job = wait_for_job_via_client(client, child)
    assert job["status"] == "completed" and job["parent_job_id"] == "prior"


def test_recovery_respects_catalog_origin_and_terminal_status():
    row = dict(type="thumbnails", workspace_id=7, status="failed", origin="user", config={})
    assert recovery.launch_for(row, 7)
    assert recovery.launch_for(row, 6) is None
    assert recovery.launch_for(dict(row, origin="system"), 7) is None
    assert recovery.launch_for(dict(row, status="queued"), 7) is None
    assert recovery.launch_for(dict(row, status="running"), 7) is None


def test_recovery_validates_lost_collection(app_and_db):
    app, db = app_and_db
    seed(db, "previews", {"photo_ids": None, "collection_id": 87654})
    response = app.test_client().post("/api/jobs/prior/restart", json={})
    assert response.status_code == 409 and "collection" in response.json["error"]


def test_pipeline_recovery_uses_resolved_stage_choices(app_and_db, monkeypatch):
    import pipeline_job

    app, db = app_and_db
    client = app.test_client()
    collection = db.collections.add("Birds", "[]")
    db.commit()
    launches = []

    def run(job, runner, db_path, workspace, params, **kwargs):
        launches.append(params)
        return {"ok": False}

    monkeypatch.setattr(pipeline_job, "run_pipeline_job", run)
    body = dict(collection_id=collection, skip_classify=True, skip_regroup=True, skip_eye_keypoints=True,
                skip_extract_masks=True, miss_enabled=False, exclude_photo_ids=[2])
    first = client.post("/api/jobs/pipeline", json=body)
    assert first.status_code == 200, first.json
    jid = first.json["job_id"]
    wait_for_job_via_client(client, jid, wait_for_history=True)
    second = client.post(f"/api/jobs/{jid}/restart")
    assert second.status_code == 200, second.json
    child = wait_for_job_via_client(client, second.json["job_id"], wait_for_history=True)
    assert child["parent_job_id"] == jid
    assert len(launches) == 2 and launches[0] == launches[1]


def test_bulk_control_preserves_safety_pauses(app_and_db):
    app, db = app_and_db
    client = app.test_client()
    runner = app._job_runner
    release = threading.Event()

    def work(job):
        assert release.wait(synchronization_timeout(10))
        return {}

    ids = [runner.start(kind, work, workspace_id=db.catalog_key)
           for kind in ("previews", "pipeline", "scan", "batch-delete")]
    try:
        assert runner.pause_job(ids[1], cause="space")
        runner.push_event(ids[2], "progress", {"pause_reason": "Drive offline"})
        assert runner.pause_job(ids[2])
        for action in ("pause", "resume"):
            response = client.post("/api/jobs/control", json={"action": action, "job_ids": [*ids, *ids]})
            assert response.json == {"changed": [ids[0]]}
        assert runner.pause_requested(ids[1]) and runner.pause_requested(ids[2])
    finally:
        for job_id in ids:
            runner.cancel_job(job_id)
        release.set()


@pytest.mark.parametrize("cancel", [False, True])
def test_repeat_check_parks_only_after_unwinding(cancel):
    lock = threading.Lock()
    attempts = []

    class Runner:
        def pause_requested(self, jid):
            return len(attempts) == 1

        def cancellation_requested(self, jid):
            return False

        def is_cancelled(self, jid):
            assert not lock.locked()
            return cancel

    def check(probe):
        with lock:
            attempts.append(1)
            probe()
            return "done"

    if cancel:
        with pytest.raises(JobCancelled):
            repeat_on_pause(Runner(), "job", check)
        assert len(attempts) == 1
    else:
        assert repeat_on_pause(Runner(), "job", check) == "done"
        assert len(attempts) == 2


def test_preview_recovery_keeps_completed_file(client_with_photo):
    app, db, pid = client_with_photo
    client = app.test_client()
    body = {"photo_ids": [pid], "collection_id": None}
    first = client.post("/api/jobs/previews", json=body)
    done = wait_for_job_via_client(client, first.json["job_id"], wait_for_history=True)
    assert done["result"]["generated"] == 1
    seed(db, "previews", body, status="running")
    JobHistory().startup_sweep(db)
    response = client.post("/api/jobs/prior/restart")
    recovered = wait_for_job_via_client(client, response.json["job_id"])
    assert recovered["result"]["skipped"] == 1
    assert recovered["result"]["generated"] == 0


@pytest.mark.parametrize("action", ["cancel", "resume"])
def test_location_job_can_park_after_committing_one_batch(app_and_db, monkeypatch, action):
    from web import batch
    from web.operations import Operation

    app, db = app_and_db
    client = app.test_client()
    entered = threading.Event()
    release = threading.Event()
    batches = []
    original = Operation.checkpoint_result

    def after_commit(op, **counts):
        original(op, **counts)
        batches.append(counts["completed"])
        entered.set()
        assert release.wait(synchronization_timeout(8))

    monkeypatch.setattr(batch, "MAX_SELECTION_PHOTOS", 1)
    monkeypatch.setattr(Operation, "checkpoint_result", after_commit)
    ids = sorted(db.photos.get_ids())[:2]
    reply = client.post("/api/jobs/assign-locations", json={"photo_ids": ids, "text": True, "name": "Marsh"})
    jid = reply.json["job_id"]
    try:
        assert entered.wait(synchronization_timeout(8))
        assert client.post(f"/api/jobs/{jid}/pause").status_code == 200
    finally:
        release.set()
    wait_for_job_via_client(client, jid, terminal=("paused",), timeout=6)
    assert batches == [1]
    with db.transaction(immediate=True):
        assert client.get(f"/api/jobs/{jid}").json["status"] == "paused"
    assert client.post(f"/api/jobs/{jid}/{action}").status_code == 200
    job = wait_for_job_via_client(client, jid)
    assert job["status"] == ("cancelled" if action == "cancel" else "completed")
    assert batches == ([1] if action == "cancel" else [1, 2])


def test_folder_pause_rolls_back_before_parking_and_checks_again(app_and_db, monkeypatch):
    from repositories.folders import FolderRepository

    app, db = app_and_db
    client = app.test_client()
    entered = threading.Event()
    release = threading.Event()
    attempts = []
    check = FolderRepository.check_health

    def probe(repo, **kwargs):
        attempts.append(1)
        repo.conn.execute("UPDATE folders SET status='missing'")
        entered.set()
        assert release.wait(synchronization_timeout(8))
        kwargs["checkpoint"]()
        return check(repo, **kwargs)

    monkeypatch.setattr(FolderRepository, "check_health", probe)
    previous = db.folders.missing()
    response = client.post("/api/jobs/folder-health", json={})
    jid = response.json["job_id"]
    try:
        assert entered.wait(synchronization_timeout(8))
        assert client.post(f"/api/jobs/{jid}/pause").status_code == 200
    finally:
        release.set()
    wait_for_job_via_client(client, jid, terminal=("paused",), timeout=6)
    with db.transaction(immediate=True):
        assert db.folders.missing() == previous
    assert client.post(f"/api/jobs/{jid}/resume").status_code == 200
    assert wait_for_job_via_client(client, jid)["status"] == "completed"
    assert attempts == [1, 1]
