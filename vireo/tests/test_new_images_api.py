import os
import sys
import time

from testing.waits import synchronization_timeout

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

import pytest
from PIL import Image
from services import photo_ingest, workspace_folders


def _touch_image(path):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    Image.new("RGB", (1, 1), "white").save(path, "JPEG")


@pytest.fixture(autouse=True)
def _clear_shared_new_images_cache():
    from new_images_cache import get_shared_cache
    get_shared_cache().clear()
    yield
    get_shared_cache().clear()


@pytest.fixture
def app_and_db(tmp_path, monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path))
    import config as cfg
    from app import create_app
    from db import Database

    cfg.CONFIG_PATH = str(tmp_path / "config.json")
    db_path = str(tmp_path / "test.db")
    thumb_dir = str(tmp_path / "thumbs")
    os.makedirs(thumb_dir)

    db = Database(db_path)
    ws_id = db.ensure_default_workspace()
    db.commit()
    db.set_active_workspace(ws_id)

    app = create_app(db_path=db_path, thumb_cache_dir=thumb_dir)
    return app, db, ws_id, tmp_path


def _post_snapshot_until_ready(client, timeout=15.0):
    """POST the snapshot endpoint until the background walk has landed.

    A cold-cache POST kicks off the walk and answers 200 only when it finishes
    inside the endpoint's short fast-path wait. A loaded CI runner misses that
    budget and gets the 202 the real client re-polls through, so a test that
    demands 200 from a single POST is really asserting the runner is fast.
    Repeat POSTs coalesce onto the in-flight walk, so polling never spawns a
    second compute, and the 202 path has tests of its own.

    The budget goes through ``synchronization_timeout`` because the Windows
    full-suite leg has been seen to leave a one-file walk sitting past the
    fast-path wait for several seconds under load (a 5s deadline expired on
    main once). Normal passes still return in well under a second.
    """
    deadline = time.monotonic() + synchronization_timeout(timeout)
    resp = None
    while time.monotonic() < deadline:
        resp = client.post("/api/workspaces/active/new-images/snapshot")
        if resp.status_code == 200:
            return resp
        assert resp.status_code == 202, (
            f"unexpected status {resp.status_code}: {resp.get_data(as_text=True)}"
        )
        time.sleep(0.05)
    raise AssertionError(
        f"snapshot never converged; last status {resp and resp.status_code}"
    )


def test_api_new_images_reports_unscanned_files(app_and_db, monkeypatch):
    import new_images

    real_count = new_images.count_new_images_for_workspace

    def delayed_count(*args, **kwargs):
        # Exercise the pending response rather than depend on a fast runner.
        time.sleep(0.6)
        return real_count(*args, **kwargs)

    monkeypatch.setattr(new_images, "count_new_images_for_workspace", delayed_count)
    app, db, ws_id, tmp_path = app_and_db
    root = tmp_path / "shoot"
    _touch_image(str(root / "IMG.JPG"))
    workspace_folders.add_folder(db, str(root), name="shoot")

    client = app.test_client()
    resp = client.get("/api/workspaces/active/new-images")
    assert resp.status_code == 200
    data = resp.get_json()
    deadline = time.monotonic() + synchronization_timeout(5.0)
    while data.get("pending") and time.monotonic() < deadline:
        time.sleep(0.05)
        resp = client.get("/api/workspaces/active/new-images")
        assert resp.status_code == 200
        data = resp.get_json()
    assert not data.get("pending"), data
    assert data["new_count"] == 1
    assert len(data["per_root"]) == 1
    assert data["workspace_id"] == ws_id


def test_api_new_images_zero_when_fully_ingested(app_and_db):
    import time

    app, db, ws_id, tmp_path = app_and_db
    root = tmp_path / "shoot"
    _touch_image(str(root / "IMG.JPG"))
    fid = workspace_folders.add_folder(db, str(root), name="shoot")
    photo_ingest.add_photo(db, folder_id=fid, filename="IMG.JPG", extension=".JPG",
                 file_size=1, file_mtime=0.0)

    client = app.test_client()
    resp = client.get("/api/workspaces/active/new-images")
    data = resp.get_json()
    # The endpoint waits ~500ms for the background walk before returning
    # ``pending``. On loaded CI runners the walk can slip past that window,
    # so tolerate the pending state and re-poll until the cache populates.
    if data.get("pending"):
        deadline = time.monotonic() + synchronization_timeout(2.0)
        while time.monotonic() < deadline:
            time.sleep(0.05)
            data = client.get("/api/workspaces/active/new-images").get_json()
            if not data.get("pending"):
                break
    assert data["new_count"] == 0
    assert data["workspace_id"] == ws_id


def test_api_new_images_returns_pending_when_walk_is_slow(app_and_db, monkeypatch):
    """Cold-cache calls return pending instead of blocking the request thread
    on a long os.walk. Without this, the navbar's poll on app start ties up a
    Flask worker for the entire walk (observed at 12.9s on a real library)."""
    import threading

    import new_images as new_images_module

    app, db, ws_id, tmp_path = app_and_db
    root = tmp_path / "shoot"
    _touch_image(str(root / "IMG.JPG"))
    workspace_folders.add_folder(db, str(root), name="shoot")

    release = threading.Event()
    started = threading.Event()
    real_count = new_images_module.count_new_images_for_workspace

    def slow_count(*args, **kwargs):
        started.set()
        # Block until the test releases us, so the kickoff thread is still
        # in flight when the request returns.
        release.wait(timeout=synchronization_timeout(5))
        return real_count(*args, **kwargs)

    monkeypatch.setattr(new_images_module, "count_new_images_for_workspace", slow_count)

    client = app.test_client()
    try:
        resp = client.get("/api/workspaces/active/new-images")
        assert resp.status_code == 200
        data = resp.get_json()
        assert data.get("pending") is True, (
            f"expected pending=True while walk is in flight, got {data!r}"
        )
        assert data["new_count"] is None
        assert data["workspace_id"] == ws_id
        # The endpoint must have actually kicked off the background compute.
        # The worker thread opens its own DB before calling the walk fn, so
        # on loaded CI runners it can still be inside Database.__init__ when
        # the endpoint's 500ms wait times out and returns pending. Give the
        # worker a bounded moment to actually reach slow_count.
        assert started.wait(timeout=synchronization_timeout(2.0))
    finally:
        # Let the background thread finish before pytest tears down tmp_path,
        # otherwise it walks a deleted directory tree.
        release.set()


@pytest.mark.parametrize("query", ["", "?manual_recheck=1"])
@pytest.mark.parametrize("job_type", ["move-folder", "move-photos", "send-to-nas"])
def test_api_new_images_defers_walk_during_folder_move(app_and_db, query, job_type):
    """Automatic and manual checks wait while rsync moves the library."""
    import threading
    import time

    app, db, ws_id, tmp_path = app_and_db
    root = tmp_path / "shoot"
    _touch_image(str(root / "IMG.JPG"))
    workspace_folders.add_folder(db, str(root), name="shoot")

    release = threading.Event()
    move_id = app._job_runner.start(
        job_type,
        lambda _job: release.wait(timeout=synchronization_timeout(5)),
        workspace_id=ws_id,
    )
    client = app.test_client()
    try:
        resp = client.get("/api/workspaces/active/new-images" + query)
        assert resp.status_code == 200
        data = resp.get_json()
        assert data["pending"] is True
        assert data["deferred_reason"] == "storage_move_active"
        assert not any(
            job["type"] == "new_images_walk" and job["status"] == "running"
            for job in app._job_runner.list_jobs()
        )

        snapshot = client.post(
            "/api/workspaces/active/new-images/snapshot",
        )
        assert snapshot.status_code == 202
        assert snapshot.get_json()["deferred_reason"] == "storage_move_active"
    finally:
        release.set()

    deadline = time.monotonic() + synchronization_timeout(2)
    while time.monotonic() < deadline:
        if app._job_runner.get(move_id)["status"] != "running":
            break
        time.sleep(0.01)


@pytest.mark.parametrize("action", ["resume", "cancel"])
@pytest.mark.parametrize("pause_at", ["root", "entry", "publish"])
@pytest.mark.parametrize("manual_pause", [False, True])
def test_inflight_discovery_yields_to_a_new_nas_transfer(app_and_db, monkeypatch, action, pause_at, manual_pause):
    import os
    import threading

    import new_images as module
    from wait import wait_for_job_via_client

    app, db, ws_id, tmp_path = app_and_db
    root = tmp_path / "photos"
    moved = tmp_path / "moved"
    _touch_image(str(root / "bird.jpg"))
    folder = workspace_folders.add_folder(db, str(root))
    entered, next_entry, waiting, release = [threading.Event() for _ in range(4)]
    reading = threading.Event()
    closed = threading.Event()
    closed.set()  # No directory reader is open before the first root.
    runner = app._job_runner
    original_push = runner.push_event
    original_count_root = module._count_root_new_images

    def count_root(*args, **kwargs):
        if pause_at == "root" and not entered.is_set():
            entered.set()
            assert next_entry.wait(synchronization_timeout(5))
        result = original_count_root(*args, **kwargs)
        if pause_at == "publish" and not entered.is_set():
            entered.set()
            assert next_entry.wait(synchronization_timeout(5))
        return result

    def walk(top, **kwargs):
        closed.clear()
        try:
            with os.scandir(top) as entries:
                for entry in entries:
                    if pause_at == "entry":
                        entered.set()
                        assert next_entry.wait(synchronization_timeout(5))
                    kwargs["on_entry"]()
                    reading.set()
                    yield top, [], [entry.name]
        finally:
            closed.set()

    def push(job_id, kind, payload):
        original_push(job_id, kind, payload)
        if payload.get("phase") == "Waiting for photo transfer":
            waiting.set()

    def transfer_work(job):
        from db import Database

        assert release.wait(synchronization_timeout(10))
        root.rename(moved)
        with Database(db._db_path) as connection:
            connection.conn.execute("UPDATE folders SET path=? WHERE id=?", (str(moved), folder))
            connection.commit()
        return {}

    monkeypatch.setattr(module, "safe_scan_walk", walk)
    monkeypatch.setattr(module, "_count_root_new_images", count_root)
    monkeypatch.setattr(runner, "push_event", push)
    client = app.test_client()
    try:
        assert client.get("/api/workspaces/active/new-images").get_json()["pending"]
        assert entered.wait(synchronization_timeout(5))
        discovery = next(job for job in runner.list_jobs() if job["type"] == "new_images_walk")
        if manual_pause:
            assert runner.pause_job(discovery["id"])
            next_entry.set()
            wait_for_job_via_client(client, discovery["id"], terminal=("paused",), timeout=5)
            assert closed.is_set()
        transfer, _, _ = runner.start_singleton(
            "send-to-nas", transfer_work,
            singleton_key="transfer", workspace_id=ws_id, exclusive_workspace=True,
        )
        reading.clear()
        if manual_pause:
            assert runner.resume_job(discovery["id"])
        next_entry.set()
        assert waiting.wait(synchronization_timeout(5))
        assert not reading.is_set()
        assert closed.is_set(), "discovery parked with an open directory iterator"
        if action == "resume":
            release.set()
        else:
            runner.cancel_job(discovery["id"])
        result = wait_for_job_via_client(client, discovery["id"])
        assert result["status"] == ("completed" if action == "resume" else "cancelled"), result
        if action == "resume":
            assert reading.is_set()
            cached = client.get("/api/workspaces/active/new-images").get_json()
            assert cached["new_count"] == 1
            assert cached["sample"] == [str(moved / "bird.jpg")]
            assert not cached["unreachable_roots"]
        else:
            assert not reading.is_set()
        release.set()
        wait_for_job_via_client(client, transfer)
    finally:
        next_entry.set()
        release.set()


def test_api_new_images_returns_cached_after_background_compute_finishes(app_and_db):
    """Once the background walk finishes, the cache is populated and the next
    request returns the real count instantly — no second walk."""
    import time

    from new_images_cache import get_shared_cache

    app, db, ws_id, tmp_path = app_and_db
    root = tmp_path / "shoot"
    _touch_image(str(root / "IMG.JPG"))
    workspace_folders.add_folder(db, str(root), name="shoot")

    client = app.test_client()
    # First request: walk is fast on tmp_path so the 500ms wait will catch it
    # and we'll see the count synchronously. To exercise the *cache hit after
    # async compute* path we wait for the cache key to appear, then re-probe.
    resp1 = client.get("/api/workspaces/active/new-images")
    assert resp1.status_code == 200

    cache = get_shared_cache()
    deadline = time.monotonic() + synchronization_timeout(2.0)
    while time.monotonic() < deadline:
        if cache.get(db._db_path, ws_id) is not None:
            break
        time.sleep(0.01)
    assert cache.get(db._db_path, ws_id) is not None, (
        "background compute never populated the cache"
    )

    resp2 = client.get("/api/workspaces/active/new-images")
    data = resp2.get_json()
    assert data.get("pending") is None or data.get("pending") is False
    assert data["new_count"] == 1


def test_api_new_images_response_trims_sample_but_caches_full_list(app_and_db):
    """The navbar payload only needs a tiny sample, but the cache must hold
    the complete new-file list: that is what lets a banner click turn into a
    snapshot of exactly the advertised files without a second full walk."""
    import time

    from new_images_cache import get_shared_cache

    app, db, ws_id, tmp_path = app_and_db
    root = tmp_path / "shoot"
    for i in range(8):
        _touch_image(str(root / f"IMG_{i:03d}.JPG"))
    workspace_folders.add_folder(db, str(root), name="shoot")

    client = app.test_client()
    resp = client.get("/api/workspaces/active/new-images")
    assert resp.status_code == 200

    cache = get_shared_cache()
    deadline = time.monotonic() + synchronization_timeout(2.0)
    cached = None
    while time.monotonic() < deadline:
        cached = cache.get(db._db_path, ws_id)
        if cached is not None:
            break
        time.sleep(0.01)
    assert cached is not None
    assert cached["sample_complete"] is True
    assert len(cached["sample"]) == 8
    # The initial response may legitimately be pending on a loaded runner.
    # Check the response contract once the background snapshot is available.
    resp = client.get("/api/workspaces/active/new-images")
    assert resp.status_code == 200
    data = resp.get_json()
    assert data["new_count"] == 8
    assert len(data["sample"]) == 5
    assert "sample_complete" not in data


def test_api_new_images_cached_response_slices_without_full_copy(app_and_db):
    """Cached full snapshots may contain tens of thousands of paths. The
    navbar response should copy only the five paths it returns, not materialize
    the entire cached sequence before slicing."""
    from new_images_cache import get_shared_cache

    class SampleOnlySlice:
        def __bool__(self):
            return True

        def __iter__(self):
            raise AssertionError("sample should be sliced directly")

        def __getitem__(self, key):
            assert isinstance(key, slice), f"unexpected key: {key!r}"
            assert key.start is None
            assert key.stop == 5
            return [f"/tmp/IMG_{i:03d}.JPG" for i in range(5)]

    app, db, ws_id, tmp_path = app_and_db
    get_shared_cache().set(db._db_path, ws_id, {
        "new_count": 100000,
        "per_root": [],
        "sample": SampleOnlySlice(),
        "sample_complete": True,
    })

    client = app.test_client()
    resp = client.get("/api/workspaces/active/new-images")
    assert resp.status_code == 200
    data = resp.get_json()
    assert len(data["sample"]) == 5
    assert "sample_complete" not in data


def test_api_new_images_returns_error_when_compute_fails(app_and_db, monkeypatch):
    """If the background walk raises (e.g. unavailable volume, DB error), the
    endpoint must surface an error instead of looping forever on pending.

    Without this, the navbar's 3s pending re-poll keeps firing because the
    cache stays empty after every failed compute — leaving the UI in a
    permanent retry state and hammering the failing resource.
    """
    import time

    import new_images as new_images_module

    app, db, ws_id, tmp_path = app_and_db
    root = tmp_path / "shoot"
    _touch_image(str(root / "IMG.JPG"))
    workspace_folders.add_folder(db, str(root), name="shoot")

    def boom(*args, **kwargs):
        raise RuntimeError("disk unreachable")

    monkeypatch.setattr(new_images_module, "count_new_images_for_workspace", boom)

    client = app.test_client()
    resp = client.get("/api/workspaces/active/new-images")
    assert resp.status_code == 200
    data = resp.get_json()
    # Wait briefly for the worker thread to finish raising and storing the
    # error — the 500ms grace inside the endpoint may have already caught it,
    # but in case it didn't, repoll once.
    if data.get("pending"):
        deadline = time.monotonic() + synchronization_timeout(2.0)
        while time.monotonic() < deadline:
            time.sleep(0.05)
            data = client.get("/api/workspaces/active/new-images").get_json()
            if not data.get("pending"):
                break
    assert data.get("error"), f"expected an error in payload, got {data!r}"
    assert "disk unreachable" in data["error"]
    assert data.get("pending") is None or data.get("pending") is False
    assert data["new_count"] is None or data["new_count"] == 0
    assert data["workspace_id"] == ws_id


def test_api_new_images_records_job_and_history_on_cache_cold(app_and_db, monkeypatch):
    """When the new-images walk has to actually run (cache cold, no error
    backoff), a ``new_images_walk`` job appears in the active jobs
    list while it runs, and is persisted to job_history when it finishes. This is the transparency hook: the user can see the walk
    happening in the bottom panel rather than the silent background thread.
    """
    import threading
    import time

    import new_images as new_images_module

    app, db, ws_id, tmp_path = app_and_db
    root = tmp_path / "shoot"
    _touch_image(str(root / "IMG.JPG"))
    workspace_folders.add_folder(db, str(root), name="shoot")

    release = threading.Event()
    started = threading.Event()
    real_count = new_images_module.count_new_images_for_workspace

    def slow_count(*args, **kwargs):
        started.set()
        release.wait(timeout=synchronization_timeout(5))
        return real_count(*args, **kwargs)

    monkeypatch.setattr(
        new_images_module, "count_new_images_for_workspace", slow_count,
    )

    client = app.test_client()
    try:
        resp = client.get("/api/workspaces/active/new-images")
        assert resp.status_code == 200
        # While the walk is blocked, /api/jobs must show our discovery job.
        deadline = time.monotonic() + synchronization_timeout(2.0)
        walk_jobs = []
        while time.monotonic() < deadline:
            jobs_resp = client.get("/api/jobs")
            jobs_data = jobs_resp.get_json()
            walk_jobs = [
                j for j in jobs_data["active"]
                if j["type"] == "new_images_walk"
            ]
            if walk_jobs:
                break
            time.sleep(0.02)
        assert walk_jobs, (
            "expected a new_images_walk job in /api/jobs while walk is in flight"
        )
        job = walk_jobs[0]
        assert job["status"] == "running"
        assert job["workspace_id"] == ws_id
        assert job["counts_for_badge"] is True
        assert job["blocks_local_transitions"] is False
        # Job is tied to the workspace via config.workspace_name for the UI label.
        assert "workspace_name" in job["config"]
    finally:
        release.set()

    # After the walk finishes, its work remains visible in job history.
    # ``_record_job_started`` writes a running row before the work begins,
    # and ``_persist_job`` overwrites it with the terminal status once the
    # worker's finally clause runs. The in-memory status transitions to
    # "completed" before that overwrite, so a poll on ``/api/jobs`` alone
    # races the persist: ``/api/jobs/history`` (which filters to terminal
    # statuses) misses a row that ``_record_job_started`` already wrote as
    # ``running``. ``wait_for_job_via_client(wait_for_history=True)`` blocks
    # until ``job["_persisted"]`` fires — the same synchronization the
    # shared helper documents for this exact class of reader.
    from wait import wait_for_job_via_client
    wait_for_job_via_client(client, job["id"], wait_for_history=True)
    history_rows = db.conn.execute(
        "SELECT id FROM job_history WHERE type = 'new_images_walk'"
    ).fetchall()
    assert len(history_rows) == 1
    history = client.get("/api/jobs/history").get_json()
    recorded = next(j for j in history if j["id"] == job["id"])
    assert recorded["status"] == "completed"
    assert recorded["duration"] is not None


def test_api_new_images_job_marked_failed_when_walk_raises(app_and_db, monkeypatch):
    """If the cache worker raises (unreadable volume, DB error, etc.) the
    ephemeral job must be reported as ``failed`` rather than ``completed``.

    Without this, /api/jobs and /api/workspaces/active/new-images disagree:
    the endpoint surfaces an error via get_recent_error but the job entry
    still says it succeeded — misleading the user about what actually
    happened.
    """
    import time

    import new_images as new_images_module

    app, db, ws_id, tmp_path = app_and_db
    root = tmp_path / "shoot"
    _touch_image(str(root / "IMG.JPG"))
    workspace_folders.add_folder(db, str(root), name="shoot")

    def boom(*args, **kwargs):
        raise RuntimeError("disk unreachable")

    monkeypatch.setattr(
        new_images_module, "count_new_images_for_workspace", boom,
    )

    client = app.test_client()
    client.get("/api/workspaces/active/new-images")

    deadline = time.monotonic() + synchronization_timeout(2.0)
    walk_job = None
    while time.monotonic() < deadline:
        active = client.get("/api/jobs").get_json()["active"]
        candidates = [j for j in active if j["type"] == "new_images_walk"]
        if candidates and candidates[0]["status"] in ("failed", "completed"):
            walk_job = candidates[0]
            break
        time.sleep(0.02)

    assert walk_job is not None, "ephemeral new_images_walk job never finished"
    assert walk_job["status"] == "failed", (
        f"job should be 'failed' when walk raised, got {walk_job['status']}; "
        f"errors={walk_job.get('errors')}"
    )
    # The walker's exception message is preserved on the job so the user can
    # see WHY it failed in the bottom panel, not just that something failed.
    assert any("disk unreachable" in e for e in walk_job["errors"]), (
        f"job errors should include the walker's failure message; "
        f"got {walk_job['errors']}"
    )


def test_api_new_images_no_extra_job_on_cache_hit(app_and_db):
    """A second request that hits the cache must NOT spawn another job entry —
    only the cache-cold path surfaces a job, otherwise every navbar poll
    would clutter the jobs list.
    """
    import time

    from new_images_cache import get_shared_cache

    app, db, ws_id, tmp_path = app_and_db
    root = tmp_path / "shoot"
    _touch_image(str(root / "IMG.JPG"))
    workspace_folders.add_folder(db, str(root), name="shoot")

    client = app.test_client()
    # Prime the cache.
    client.get("/api/workspaces/active/new-images")
    cache = get_shared_cache()
    deadline = time.monotonic() + synchronization_timeout(2.0)
    while time.monotonic() < deadline:
        if cache.get(db._db_path, ws_id) is not None:
            break
        time.sleep(0.01)
    assert cache.get(db._db_path, ws_id) is not None

    # Wait for any prior job to leave the running state, then count.
    deadline = time.monotonic() + synchronization_timeout(2.0)
    while time.monotonic() < deadline:
        active = client.get("/api/jobs").get_json()["active"]
        if not any(j["type"] == "new_images_walk" and j["status"] == "running"
                   for j in active):
            break
        time.sleep(0.02)

    before = sum(
        1 for j in client.get("/api/jobs").get_json()["active"]
        if j["type"] == "new_images_walk"
    )
    # Cache hit — should not spawn anything new.
    client.get("/api/workspaces/active/new-images")
    after = sum(
        1 for j in client.get("/api/jobs").get_json()["active"]
        if j["type"] == "new_images_walk"
    )
    assert after == before, (
        f"cache hits must not spawn new jobs (before={before}, after={after})"
    )


def test_api_new_images_does_not_hot_loop_on_persistent_failure(app_and_db, monkeypatch):
    """Repeated requests within the error backoff window must not spawn a
    fresh compute every time — otherwise a broken volume gets hammered by
    every navbar poll across every open page."""
    import threading
    import time

    import new_images as new_images_module

    app, db, ws_id, tmp_path = app_and_db
    root = tmp_path / "shoot"
    _touch_image(str(root / "IMG.JPG"))
    workspace_folders.add_folder(db, str(root), name="shoot")

    call_count = {"n": 0}
    lock = threading.Lock()

    def boom(*args, **kwargs):
        with lock:
            call_count["n"] += 1
        raise RuntimeError("disk unreachable")

    monkeypatch.setattr(new_images_module, "count_new_images_for_workspace", boom)

    client = app.test_client()
    # Fire one request; wait for compute to finish and the error to land.
    client.get("/api/workspaces/active/new-images")
    deadline = time.monotonic() + synchronization_timeout(2.0)
    while time.monotonic() < deadline:
        if call_count["n"] >= 1:
            break
        time.sleep(0.01)
    initial = call_count["n"]
    assert initial >= 1, "compute_fn was never called for the first request"

    # Hammer the endpoint several more times immediately. Each call is
    # within the error backoff window so no new compute should fire.
    for _ in range(5):
        client.get("/api/workspaces/active/new-images")
    # Give any spurious thread a moment to actually hit boom().
    time.sleep(0.1)
    assert call_count["n"] == initial, (
        f"compute_fn called {call_count['n']} times; expected backoff after "
        f"{initial} call(s)"
    )


def test_api_new_images_returns_null_workspace_when_none_active(app_and_db, monkeypatch):
    app, db, ws_id, tmp_path = app_and_db
    # Each request creates its own Database via _get_db(), which auto-restores
    # the last-used workspace. To simulate "no active workspace", patch
    # set_active_workspace to a no-op so the per-request db starts with
    # _active_workspace_id = None.
    from db import Database
    monkeypatch.setattr(Database, "set_active_workspace",
                        lambda self, ws_id: None)

    client = app.test_client()
    resp = client.get("/api/workspaces/active/new-images")
    assert resp.status_code == 200
    data = resp.get_json()
    assert data["workspace_id"] is None
    assert data["new_count"] == 0
    assert data["per_root"] == []


def test_post_snapshot_creates_row_with_current_new_images(app_and_db):
    app, db, ws_id, tmp_path = app_and_db
    folder = tmp_path / "photos"
    folder.mkdir()
    workspace_folders.add_folder(db, str(folder))
    _touch_image(str(folder / "IMG_001.JPG"))
    _touch_image(str(folder / "IMG_002.JPG"))

    with app.test_client() as client:
        resp = _post_snapshot_until_ready(client)
        data = resp.get_json()
        assert data["file_count"] == 2
        assert isinstance(data["snapshot_id"], int)
        assert str(folder) in data["folders"]

    snap = db.workspaces.get_new_images_snapshot(data["snapshot_id"])
    assert snap["file_count"] == 2


def test_post_snapshot_reuses_live_navbar_cache_without_rewalk(app_and_db, monkeypatch):
    """The banner count the user clicks came from the cached walk, so the
    snapshot must be built from exactly that entry — instantly, with no
    re-walk. On a large network volume a forced re-walk takes minutes, which
    is what used to strand the click on a frozen "Preparing..." button.
    Files that land on disk after the cached walk are deliberately NOT in
    the snapshot: the next probe picks them up and the banner reappears
    (self-healing), keeping the snapshot honest to what the banner said."""
    import new_images as new_images_module
    from new_images_cache import get_shared_cache

    app, db, ws_id, tmp_path = app_and_db
    folder = tmp_path / "photos"
    folder.mkdir()
    workspace_folders.add_folder(db, str(folder))

    # Simulate the navbar's cache after an earlier probe: two images were
    # on disk and captured in the (complete) sample.
    old_paths = [str(folder / "IMG_001.JPG"), str(folder / "IMG_002.JPG")]
    for p in old_paths:
        _touch_image(p)
    get_shared_cache().set(db._db_path, ws_id, {
        "new_count": len(old_paths),
        "per_root": [{"folder_id": 1, "path": str(folder), "new_count": len(old_paths)}],
        "sample": list(old_paths),
        "sample_complete": True,
    })

    # A third image lands on disk between the navbar probe and the click.
    fresh_path = str(folder / "IMG_003.JPG")
    _touch_image(fresh_path)

    def boom(*args, **kwargs):
        raise AssertionError("click must not trigger a re-walk while the cache is live")

    monkeypatch.setattr(
        new_images_module, "count_new_images_for_workspace", boom,
    )

    with app.test_client() as client:
        resp = client.post("/api/workspaces/active/new-images/snapshot")
        assert resp.status_code == 200
        data = resp.get_json()
        assert data["file_count"] == 2, (
            f"expected snapshot of the advertised cached set, got {data!r}"
        )

    snap = db.workspaces.get_new_images_snapshot(data["snapshot_id"])
    assert snap["file_paths"] == old_paths
    assert fresh_path not in snap["file_paths"]


def test_post_snapshot_reuses_walk_across_polls(app_and_db, monkeypatch):
    """The client polls the snapshot endpoint on 202 responses. Once the
    fresh walk this session kicked off populates the cache, subsequent
    polls must reuse that result rather than tearing it down and starting
    yet another walk — otherwise polling would livelock, never converging
    on a snapshot."""
    import threading

    import new_images as new_images_module

    app, db, ws_id, tmp_path = app_and_db
    folder = tmp_path / "photos"
    _touch_image(str(folder / "IMG_001.JPG"))
    workspace_folders.add_folder(db, str(folder))

    call_count = {"n": 0}
    started = threading.Event()
    release = threading.Event()
    lock = threading.Lock()
    real_count = new_images_module.count_new_images_for_workspace

    def counting_slow(*args, **kwargs):
        with lock:
            call_count["n"] += 1
        started.set()
        release.wait(timeout=synchronization_timeout(5))
        return real_count(*args, **kwargs)

    monkeypatch.setattr(
        new_images_module, "count_new_images_for_workspace", counting_slow,
    )

    try:
        with app.test_client() as client:
            # First POST kicks off the walk; walk is blocked in-flight.
            first = client.post("/api/workspaces/active/new-images/snapshot")
            assert first.status_code == 202
            assert started.wait(timeout=synchronization_timeout(2.0))
            calls_after_first = call_count["n"]

            # A poll arriving before the walk finishes must coalesce, not
            # spawn a second walk.
            second = client.post("/api/workspaces/active/new-images/snapshot")
            assert second.status_code == 202
            assert call_count["n"] == calls_after_first, (
                "poll during in-flight walk must not spawn another compute"
            )

            # Let the walk finish, then poll again — this time the endpoint
            # should reuse the fresh cache and return the snapshot without
            # walking a third time.
            release.set()

            resp = _post_snapshot_until_ready(client, timeout=2.0)
            assert resp.get_json()["file_count"] == 1
            assert call_count["n"] == calls_after_first, (
                f"post-walk poll must not spawn another compute; "
                f"call_count={call_count['n']} vs baseline {calls_after_first}"
            )
    finally:
        release.set()


def test_post_snapshot_coalesces_onto_inflight_navbar_walk(
        app_and_db, monkeypatch):
    """A click while the navbar's walk is still running must ride that walk
    — return 202 without tearing it down or starting a parallel one — and
    then snapshot the walk's result once it lands. Restarting the walk on
    every click is what made large-library clicks never converge."""
    import threading

    import new_images as new_images_module
    from new_images_cache import get_shared_cache

    app, db, ws_id, tmp_path = app_and_db
    folder = tmp_path / "photos"
    folder.mkdir()
    workspace_folders.add_folder(db, str(folder))
    old_path = str(folder / "IMG_001.JPG")
    _touch_image(old_path)

    walk_started = threading.Event()
    walk_release = threading.Event()
    extra_calls = {"n": 0}

    def inflight_navbar_compute():
        walk_started.set()
        walk_release.wait(timeout=synchronization_timeout(5))
        return {
            "new_count": 1,
            "per_root": [{"folder_id": 1, "path": str(folder), "new_count": 1}],
            "sample": [old_path],
            "sample_complete": True,
        }

    def unexpected_second_walk(*args, **kwargs):
        extra_calls["n"] += 1
        raise AssertionError("POST must coalesce, not start a second walk")

    cache = get_shared_cache()
    cache.kickoff_compute(db._db_path, ws_id, inflight_navbar_compute)
    assert walk_started.wait(timeout=synchronization_timeout(2)), "navbar walk never started"
    monkeypatch.setattr(
        new_images_module, "count_new_images_for_workspace",
        unexpected_second_walk,
    )

    try:
        with app.test_client() as client:
            first = client.post("/api/workspaces/active/new-images/snapshot")
            assert first.status_code == 202
            body = first.get_json()
            assert body["pending"] is True
            assert extra_calls["n"] == 0

            walk_release.set()
            resp = _post_snapshot_until_ready(client, timeout=2.0)
            data = resp.get_json()
            assert data["file_count"] == 1
            assert extra_calls["n"] == 0

        snap = db.workspaces.get_new_images_snapshot(data["snapshot_id"])
        assert snap["file_paths"] == [old_path]
    finally:
        walk_release.set()


def test_post_snapshot_surfaces_async_error_without_retry_loop(
        app_and_db, monkeypatch):
    """If a snapshot-owned async walk fails after returning 202, the next poll
    should surface that error and stop the snapshot session. It must not clear
    the failure by invalidating again and start a new full walk every poll."""
    import threading
    import time

    import new_images as new_images_module

    app, db, ws_id, tmp_path = app_and_db
    folder = tmp_path / "photos"
    _touch_image(str(folder / "IMG_001.JPG"))
    workspace_folders.add_folder(db, str(folder))

    call_count = {"n": 0}
    started = threading.Event()
    release = threading.Event()

    def slow_boom(*args, **kwargs):
        call_count["n"] += 1
        started.set()
        release.wait(timeout=synchronization_timeout(5))
        raise RuntimeError("disk unreachable")

    monkeypatch.setattr(
        new_images_module, "count_new_images_for_workspace", slow_boom,
    )

    try:
        with app.test_client() as client:
            first = client.post("/api/workspaces/active/new-images/snapshot")
            assert first.status_code == 202
            assert started.wait(timeout=synchronization_timeout(2.0))
            assert call_count["n"] == 1

            release.set()
            deadline = time.monotonic() + synchronization_timeout(2.0)
            error_resp = None
            while time.monotonic() < deadline:
                error_resp = client.post(
                    "/api/workspaces/active/new-images/snapshot",
                )
                if error_resp.status_code == 500:
                    break
                time.sleep(0.05)

            assert error_resp is not None and error_resp.status_code == 500
            assert "disk unreachable" in error_resp.get_json()["error"]

            for _ in range(3):
                retry = client.post("/api/workspaces/active/new-images/snapshot")
                assert retry.status_code == 500
            time.sleep(0.1)
            assert call_count["n"] == 1, (
                f"snapshot polls should not restart failed walks inside "
                f"backoff; got {call_count['n']} calls"
            )
    finally:
        release.set()


def test_post_snapshot_second_click_reuses_cache_until_invalidated(app_and_db, monkeypatch):
    """A second click while the cached walk is still live reuses it — same
    advertised set, no re-walk. Once the cache is invalidated (what every
    scan and import does via ``invalidate_new_images_after_scan``), the next
    click re-walks and picks up files that arrived in between. That is the
    self-healing contract that replaced the old force-a-walk-per-click
    behavior, which took minutes per click on large network volumes."""
    import new_images as new_images_module
    from new_images_cache import get_shared_cache

    app, db, ws_id, tmp_path = app_and_db
    folder = tmp_path / "photos"
    _touch_image(str(folder / "IMG_001.JPG"))
    workspace_folders.add_folder(db, str(folder))

    call_count = {"n": 0}
    real_count = new_images_module.count_new_images_for_workspace

    def counting(*args, **kwargs):
        call_count["n"] += 1
        return real_count(*args, **kwargs)

    monkeypatch.setattr(
        new_images_module, "count_new_images_for_workspace", counting,
    )

    with app.test_client() as client:
        first = _post_snapshot_until_ready(client)
        assert first.get_json()["file_count"] == 1
        calls_after_first = call_count["n"]
        assert calls_after_first >= 1

        # User copies another image, then clicks again while the cache is
        # live: same set as advertised, no walk. Cache hits are synchronous,
        # so a single POST is deterministic here.
        _touch_image(str(folder / "IMG_002.JPG"))
        second = client.post("/api/workspaces/active/new-images/snapshot")
        assert second.status_code == 200
        assert second.get_json()["file_count"] == 1
        assert call_count["n"] == calls_after_first, (
            f"second click within cache TTL must not re-walk; "
            f"call_count went {calls_after_first} -> {call_count['n']}"
        )

        # A scan/import invalidates the cache; the next click re-walks and
        # sees the new arrival.
        get_shared_cache().invalidate_workspaces(db._db_path, [ws_id])
        third = _post_snapshot_until_ready(client)
        assert third.get_json()["file_count"] == 2, (
            "post-invalidation click must recompute and pick up the new file"
        )
        assert call_count["n"] > calls_after_first


def test_post_snapshot_returns_pending_when_cache_is_incomplete(app_and_db, monkeypatch):
    import threading

    import new_images as new_images_module

    app, db, ws_id, tmp_path = app_and_db
    folder = tmp_path / "photos"
    _touch_image(str(folder / "IMG_001.JPG"))
    workspace_folders.add_folder(db, str(folder))

    release = threading.Event()
    started = threading.Event()
    real_count = new_images_module.count_new_images_for_workspace

    def slow_count(*args, **kwargs):
        started.set()
        release.wait(timeout=synchronization_timeout(5))
        return real_count(*args, **kwargs)

    monkeypatch.setattr(
        new_images_module, "count_new_images_for_workspace", slow_count,
    )

    try:
        with app.test_client() as client:
            resp = client.post("/api/workspaces/active/new-images/snapshot")
            assert resp.status_code == 202
            body = resp.get_json()
            assert body["pending"] is True
            # Pending responses carry live walk progress so the client can
            # show real numbers instead of an opaque spinner.
            assert "files_checked" in body
            assert "new_count_so_far" in body
            assert started.wait(timeout=synchronization_timeout(2.0))
    finally:
        release.set()


def test_post_snapshot_202_reports_live_walk_progress(app_and_db, monkeypatch):
    """While the walk runs, snapshot polls must report its live totals so the
    pipeline page can show "N files checked, M new so far" instead of an
    opaque spinner — the transparency requirement for multi-minute walks."""
    import threading
    import time

    import new_images as new_images_module

    app, db, ws_id, tmp_path = app_and_db
    folder = tmp_path / "photos"
    _touch_image(str(folder / "IMG_001.JPG"))
    workspace_folders.add_folder(db, str(folder))

    release = threading.Event()

    def slow_count(*args, progress_callback=None, **kwargs):
        assert progress_callback is not None, (
            "POST-spawned walks must wire the transparency progress callback"
        )
        progress_callback(1234, 56)
        release.wait(timeout=synchronization_timeout(5))
        return {
            "new_count": 1,
            "per_root": [],
            "sample": [str(folder / "IMG_001.JPG")],
            "sample_complete": True,
        }

    monkeypatch.setattr(
        new_images_module, "count_new_images_for_workspace", slow_count,
    )

    try:
        with app.test_client() as client:
            deadline = time.monotonic() + synchronization_timeout(2.0)
            body = None
            while time.monotonic() < deadline:
                resp = client.post("/api/workspaces/active/new-images/snapshot")
                assert resp.status_code == 202
                body = resp.get_json()
                if body.get("files_checked"):
                    break
                time.sleep(0.02)
            assert body is not None
            assert body["pending"] is True
            assert body["files_checked"] == 1234
            assert body["new_count_so_far"] == 56
    finally:
        release.set()


def test_post_snapshot_registers_job_when_walk_needed(
        app_and_db, monkeypatch):
    """A click-triggered walk must be just as visible in the bottom panel as
    a navbar-triggered one: same recorded ``new_images_walk`` job."""
    import threading
    import time

    import new_images as new_images_module

    app, db, ws_id, tmp_path = app_and_db
    folder = tmp_path / "photos"
    _touch_image(str(folder / "IMG_001.JPG"))
    workspace_folders.add_folder(db, str(folder))

    release = threading.Event()
    started = threading.Event()
    real_count = new_images_module.count_new_images_for_workspace

    def slow_count(*args, **kwargs):
        started.set()
        release.wait(timeout=synchronization_timeout(5))
        return real_count(*args, **kwargs)

    monkeypatch.setattr(
        new_images_module, "count_new_images_for_workspace", slow_count,
    )

    try:
        with app.test_client() as client:
            resp = client.post("/api/workspaces/active/new-images/snapshot")
            assert resp.status_code == 202
            assert started.wait(timeout=synchronization_timeout(2.0))
            deadline = time.monotonic() + synchronization_timeout(2.0)
            walk_jobs = []
            while time.monotonic() < deadline:
                active = client.get("/api/jobs").get_json()["active"]
                walk_jobs = [
                    j for j in active if j["type"] == "new_images_walk"
                ]
                if walk_jobs:
                    break
                time.sleep(0.02)
            assert walk_jobs, (
                "expected a new_images_walk job in /api/jobs while the "
                "click-triggered walk is in flight"
            )
            assert walk_jobs[0]["status"] == "running"
            assert walk_jobs[0]["workspace_id"] == ws_id
    finally:
        release.set()


def test_post_snapshot_zero_new_images_returns_200(app_and_db):
    app, db, ws_id, tmp_path = app_and_db
    with app.test_client() as client:
        resp = _post_snapshot_until_ready(client)
        assert resp.get_json()["file_count"] == 0


def test_get_snapshot_returns_summary(app_and_db):
    app, db, ws_id, tmp_path = app_and_db
    folder = tmp_path / "photos"
    folder.mkdir()
    workspace_folders.add_folder(db, str(folder))
    _touch_image(str(folder / "IMG_001.JPG"))

    with app.test_client() as client:
        post = _post_snapshot_until_ready(client)
        snap_id = post.get_json()["snapshot_id"]

        resp = client.get(f"/api/workspaces/active/new-images/snapshot/{snap_id}")
        assert resp.status_code == 200
        data = resp.get_json()
        assert data["file_count"] == 1
        assert data["folder_paths"] == [str(folder)]
        assert data["folder_counts"] == {str(folder): 1}
        assert data["files_sample"][0].endswith("IMG_001.JPG")


def test_get_snapshot_unknown_id_returns_404(app_and_db):
    app, db, ws_id, tmp_path = app_and_db
    with app.test_client() as client:
        resp = client.get("/api/workspaces/active/new-images/snapshot/99999")
        assert resp.status_code == 404


def test_get_snapshot_oversized_id_returns_404_not_500(app_and_db):
    """Werkzeug's <int:> converter accepts arbitrary digit strings, producing
    Python ints larger than SQLite's signed 64-bit range. Passing those
    straight to the DB would raise OverflowError (→ 500). Treat them as
    "not found" rather than leaking a server error."""
    app, db, ws_id, tmp_path = app_and_db
    huge = 10 ** 100
    with app.test_client() as client:
        resp = client.get(f"/api/workspaces/active/new-images/snapshot/{huge}")
        assert resp.status_code == 404, (
            f"oversized snapshot id must yield 404, got {resp.status_code}"
        )


def test_get_snapshot_cross_workspace_returns_404(app_and_db):
    app, db, ws_id, tmp_path = app_and_db
    snap_id = db.workspaces.create_new_images_snapshot(["/tmp/a.jpg"])
    db.commit()
    other = db.create_workspace("Other")
    db.commit()
    # Persist the switch so per-request Database instances restore "Other" as
    # the active workspace (Database.__init__ picks the workspace with the most
    # recent last_opened_at).
    from datetime import datetime
    db.workspaces.update(other, last_opened_at=datetime.now().isoformat())
    db.commit()
    db.set_active_workspace(other)
    with app.test_client() as client:
        resp = client.get(f"/api/workspaces/active/new-images/snapshot/{snap_id}")
        assert resp.status_code == 404


def test_new_images_preview_returns_folder_preview_shape(app_and_db):
    """POST /api/import/new-images-preview returns the same shape as
    folder-preview so the pipeline renderer can group and display files."""
    app, db, ws_id, tmp_path = app_and_db
    folder = tmp_path / "shoot"
    folder.mkdir()
    workspace_folders.add_folder(db, str(folder), name="shoot")
    _touch_image(str(folder / "IMG_001.JPG"))
    _touch_image(str(folder / "sub" / "IMG_002.JPG"))

    with app.test_client() as client:
        post = _post_snapshot_until_ready(client)
        snap_id = post.get_json()["snapshot_id"]

        resp = client.post(
            "/api/import/new-images-preview",
            json={"snapshot_id": snap_id},
        )
        assert resp.status_code == 200
        data = resp.get_json()

    assert data["total_count"] == 2
    assert data["total_size"] > 0
    assert data["duplicate_count"] == 0
    assert ".jpg" in data["type_breakdown"]
    assert data["type_breakdown"][".jpg"] == 2
    assert len(data["files"]) == 2

    files_by_name = {f["filename"]: f for f in data["files"]}
    assert set(files_by_name) == {"IMG_001.JPG", "IMG_002.JPG"}
    for f in data["files"]:
        assert f["path"]
        assert f["extension"] == ".jpg"
        assert f["size"] > 0
        assert "thumb_url" in f
        assert f["subfolder"]

    subfolders = {f["subfolder"] for f in data["files"]}
    assert len(subfolders) == 2


def test_new_images_preview_missing_snapshot_id(app_and_db):
    app, db, ws_id, tmp_path = app_and_db
    with app.test_client() as client:
        resp = client.post("/api/import/new-images-preview", json={})
        assert resp.status_code == 400


def test_new_images_preview_unknown_snapshot_returns_404(app_and_db):
    app, db, ws_id, tmp_path = app_and_db
    with app.test_client() as client:
        resp = client.post(
            "/api/import/new-images-preview",
            json={"snapshot_id": 99999},
        )
        assert resp.status_code == 404


def test_new_images_preview_leaves_out_excluded_folders(app_and_db):
    """The preview shows exactly what Start would import: files directly in
    a left-out folder are gone, its captured subfolders are not."""
    app, db, ws_id, tmp_path = app_and_db
    root = tmp_path / "photos"
    child = root / "2020-10-08"
    _touch_image(str(root / "parent.jpg"))
    _touch_image(str(child / "child.jpg"))
    workspace_folders.add_folder(db, str(root))
    snap_id = db.workspaces.create_new_images_snapshot([
        str(root / "parent.jpg"), str(child / "child.jpg"),
    ])
    db.commit()

    with app.test_client() as client:
        resp = client.post("/api/import/new-images-preview", json={
            "snapshot_id": snap_id, "exclude_folders": [str(root)],
        })
        assert resp.status_code == 200, resp.get_json()
        data = resp.get_json()
        assert data["total_count"] == 1
        assert [f["filename"] for f in data["files"]] == ["child.jpg"]

        for bad in ([str(tmp_path / "elsewhere")], [str(root), str(child)]):
            resp = client.post("/api/import/new-images-preview", json={
                "snapshot_id": snap_id, "exclude_folders": bad,
            })
            assert resp.status_code == 400, bad


def test_new_images_preview_scopes_roots_to_active_workspace(app_and_db):
    """Subfolder grouping must only consider folders in the active workspace.
    A folder in a different workspace whose path is a longer prefix of a
    snapshot file path must not win the prefix match and leak its name."""
    app, db, ws_a, tmp_path = app_and_db

    # Workspace A owns /photos/shoot_a (active when we add it, auto-linked)
    shoot_a = tmp_path / "photos" / "shoot_a"
    shoot_a.mkdir(parents=True)
    _touch_image(str(shoot_a / "pic.jpg"))
    workspace_folders.add_folder(db, str(shoot_a), name="shoot_a-in-ws-A")

    # Workspace B owns /photos/shoot_a/inner — a longer prefix that, if
    # not filtered by workspace, would steal the subfolder label. Switch
    # active workspace before creating so add_folder auto-links to B only.
    ws_b = db.create_workspace("Other")
    db.commit()
    db.set_active_workspace(ws_b)
    inner = shoot_a / "inner"
    inner.mkdir()
    _touch_image(str(inner / "deep.jpg"))
    workspace_folders.add_folder(db, str(inner), name="inner-in-ws-B")
    db.set_active_workspace(ws_a)

    snap_id = db.workspaces.create_new_images_snapshot([
        str(shoot_a / "pic.jpg"),
        str(inner / "deep.jpg"),
    ])
    db.commit()

    with app.test_client() as client:
        resp = client.post(
            "/api/import/new-images-preview",
            json={"snapshot_id": snap_id},
        )
        assert resp.status_code == 200
        data = resp.get_json()

    subfolders = {f["subfolder"] for f in data["files"]}
    for sf in subfolders:
        assert "inner-in-ws-B" not in sf, (
            f"Leaked folder label from workspace B: {sf}"
        )


def test_new_images_preview_groups_by_top_level_root_not_scanned_descendants(app_and_db):
    """The scanner auto-registers every descendant folder and auto-links
    it to the active workspace (db.py:1108, scanner.py _ensure_folder).
    A preview that uses all linked folders as candidate roots would pick
    the deepest nested descendant as the subfolder label, hiding the
    actual top-level source root. Verify grouping resolves to the
    user-mapped root, not an auto-registered subfolder."""
    app, db, ws_id, tmp_path = app_and_db
    root = tmp_path / "shoot"
    (root / "trip1").mkdir(parents=True)
    _touch_image(str(root / "edge.jpg"))
    _touch_image(str(root / "trip1" / "bird.jpg"))

    # Simulate the post-scan state: top-level root + auto-registered
    # descendant both linked to the active workspace.
    root_id = workspace_folders.add_folder(db, str(root), name="shoot")
    workspace_folders.add_folder(db, str(root / "trip1"), name="trip1", parent_id=root_id)

    snap_id = db.workspaces.create_new_images_snapshot([
        str(root / "edge.jpg"),
        str(root / "trip1" / "bird.jpg"),
    ])
    db.commit()

    with app.test_client() as client:
        resp = client.post(
            "/api/import/new-images-preview",
            json={"snapshot_id": snap_id},
        )
        assert resp.status_code == 200
        data = resp.get_json()

    files_by_name = {f["filename"]: f for f in data["files"]}
    # The top-level root's basename must appear in every subfolder so the
    # user sees which source the files came from — not just "trip1".
    for fname, f in files_by_name.items():
        assert "shoot" in f["subfolder"], (
            f"{fname} grouped under {f['subfolder']!r} — lost its top-level root"
        )


def test_new_images_preview_disambiguates_duplicate_basenames(app_and_db):
    """Two mapped roots with the same basename (e.g. /mnt/cardA/DCIM and
    /mnt/cardB/DCIM) must produce distinct subfolder labels — otherwise
    the preview grid groups their files together and a single group-level
    checkbox toggles photos from unrelated sources."""
    app, db, ws_id, tmp_path = app_and_db

    # Two sources with identical leaf names.
    card_a = tmp_path / "mnt" / "cardA" / "DCIM"
    card_b = tmp_path / "mnt" / "cardB" / "DCIM"
    card_a.mkdir(parents=True)
    card_b.mkdir(parents=True)
    _touch_image(str(card_a / "a.jpg"))
    _touch_image(str(card_b / "b.jpg"))
    workspace_folders.add_folder(db, str(card_a), name="DCIM")
    workspace_folders.add_folder(db, str(card_b), name="DCIM")

    snap_id = db.workspaces.create_new_images_snapshot([
        str(card_a / "a.jpg"),
        str(card_b / "b.jpg"),
    ])
    db.commit()

    with app.test_client() as client:
        resp = client.post(
            "/api/import/new-images-preview",
            json={"snapshot_id": snap_id},
        )
        assert resp.status_code == 200
        data = resp.get_json()

    subfolders = {f["subfolder"] for f in data["files"]}
    assert len(subfolders) == 2, (
        f"Expected two distinct group labels, got {subfolders!r}"
    )
    for sf in subfolders:
        assert "DCIM" in sf


def test_new_images_preview_reports_missing_files(app_and_db):
    """A vanished snapshot path stays visible instead of silently shrinking
    the count the new-images banner promised."""
    app, db, ws_id, tmp_path = app_and_db
    folder = tmp_path / "shoot"
    folder.mkdir()
    workspace_folders.add_folder(db, str(folder), name="shoot")
    _touch_image(str(folder / "here.jpg"))

    # Snapshot includes a path that doesn't exist on disk.
    snap_id = db.workspaces.create_new_images_snapshot([
        str(folder / "here.jpg"),
        str(folder / "gone.jpg"),
    ])
    db.commit()

    with app.test_client() as client:
        resp = client.post(
            "/api/import/new-images-preview",
            json={"snapshot_id": snap_id},
        )
        assert resp.status_code == 200
        data = resp.get_json()
    assert data["total_count"] == 2
    assert data["available_count"] == 1
    assert data["unavailable_count"] == 1
    files = {f["filename"]: f for f in data["files"]}
    assert files["here.jpg"]["available"] is True
    assert files["gone.jpg"]["available"] is False
    assert files["gone.jpg"]["error"] == "File is no longer available"


# ---------------------------------------------------------------------------
# Polling an in-flight walk must not block; offline roots are surfaced
# ---------------------------------------------------------------------------

def test_api_new_images_polls_do_not_wait_on_an_inflight_walk(app_and_db, monkeypatch):
    """Only the request that *starts* a walk waits for it. Follow-up polls
    while the walk is still running return ``pending`` immediately.

    Regression guard for the log-spam / thread-hogging bug: with a
    multi-minute NAS walk in flight, every 3s client re-poll used to sit
    out the full grace window, so one walk produced hundreds of 0.5s
    "slow request" warnings and held a Flask worker per open tab.
    """
    import threading
    import time

    import new_images as new_images_module

    app, db, ws_id, tmp_path = app_and_db
    root = tmp_path / "shoot"
    _touch_image(str(root / "IMG.JPG"))
    workspace_folders.add_folder(db, str(root), name="shoot")

    release = threading.Event()
    started = threading.Event()

    def slow_walk(*args, **kwargs):
        started.set()
        release.wait(synchronization_timeout(10))
        return {
            "new_count": 1, "per_root": [], "sample": [str(root / "IMG.JPG")],
            "sample_complete": True, "unreachable_roots": [],
        }

    monkeypatch.setattr(new_images_module, "count_new_images_for_workspace", slow_walk)
    client = app.test_client()
    try:
        first = client.get("/api/workspaces/active/new-images").get_json()
        assert first.get("pending") is True
        assert started.wait(synchronization_timeout(2))

        t0 = time.monotonic()
        second = client.get("/api/workspaces/active/new-images").get_json()
        elapsed = time.monotonic() - t0
        assert second.get("pending") is True
        assert elapsed < 0.3, f"poll on in-flight walk blocked for {elapsed:.2f}s"
    finally:
        release.set()

    deadline = time.monotonic() + synchronization_timeout(3)
    data = client.get("/api/workspaces/active/new-images").get_json()
    while data.get("pending") and time.monotonic() < deadline:
        time.sleep(0.05)
        data = client.get("/api/workspaces/active/new-images").get_json()
    assert data["new_count"] == 1


def test_api_new_images_payload_names_unreachable_roots(app_and_db, monkeypatch):
    """The banner can only be honest about a partial count if the payload
    carries the roots the walk had to skip."""
    import time

    import new_images as new_images_module

    app, db, ws_id, tmp_path = app_and_db
    root = tmp_path / "shoot"
    _touch_image(str(root / "IMG.JPG"))
    workspace_folders.add_folder(db, str(root), name="shoot")

    def walk_with_offline_root(*args, **kwargs):
        return {
            "new_count": 1,
            "per_root": [
                {"folder_id": 1, "path": str(root), "new_count": 1},
                {"folder_id": 2, "path": "/Volumes/NAS/shoot", "new_count": 0,
                 "unreachable": True},
            ],
            "sample": [str(root / "IMG.JPG")],
            "sample_complete": True,
            "unreachable_roots": ["/Volumes/NAS/shoot"],
        }

    monkeypatch.setattr(
        new_images_module, "count_new_images_for_workspace", walk_with_offline_root,
    )
    client = app.test_client()
    data = client.get("/api/workspaces/active/new-images").get_json()
    deadline = time.monotonic() + synchronization_timeout(3)
    while data.get("pending") and time.monotonic() < deadline:
        time.sleep(0.05)
        data = client.get("/api/workspaces/active/new-images").get_json()
    assert data["new_count"] == 1
    assert data["unreachable_roots"] == ["/Volumes/NAS/shoot"]
    assert data.get("error") is None, "an offline volume is a caveat, not a failure"


def test_new_images_walk_job_completes_with_offline_caveat(app_and_db, monkeypatch):
    """The ephemeral bottom-panel job for a walk that skipped an offline root
    finishes ``completed`` (not ``failed``) and names the skipped roots, so
    the Jobs panel and the banner tell the same story."""
    import time

    import new_images as new_images_module

    app, db, ws_id, tmp_path = app_and_db
    root = tmp_path / "shoot"
    _touch_image(str(root / "IMG.JPG"))
    workspace_folders.add_folder(db, str(root), name="shoot")

    def walk_with_offline_root(*args, **kwargs):
        return {
            "new_count": 0, "per_root": [], "sample": [], "sample_complete": True,
            "unreachable_roots": ["/Volumes/NAS/shoot"],
        }

    monkeypatch.setattr(
        new_images_module, "count_new_images_for_workspace", walk_with_offline_root,
    )
    client = app.test_client()
    client.get("/api/workspaces/active/new-images")

    runner = app._job_runner
    deadline = time.monotonic() + synchronization_timeout(3)
    job = None
    while time.monotonic() < deadline:
        jobs = [j for j in runner.list_jobs() if j.get("type") == "new_images_walk"]
        if jobs and jobs[0].get("status") in ("completed", "failed"):
            job = jobs[0]
            break
        time.sleep(0.05)
    assert job is not None, "new_images_walk job never reached a terminal state"
    assert job["status"] == "completed"
    assert job.get("result", {}).get("unreachable_roots") == ["/Volumes/NAS/shoot"]


def _settled_new_images(client, timeout=3.0):
    """GET the navbar payload, waiting out any ``pending`` background walk."""
    import time

    data = client.get("/api/workspaces/active/new-images").get_json()
    deadline = time.monotonic() + timeout
    while data.get("pending") and time.monotonic() < deadline:
        time.sleep(0.05)
        data = client.get("/api/workspaces/active/new-images").get_json()
    return data


def test_recheck_rewalks_a_workspace_stuck_on_an_offline_result(app_and_db, monkeypatch):
    """"Check again" drops the cached partial answer so the very next poll
    walks for real, instead of serving the offline notice until the 30s
    partial-result TTL happens to expire."""
    import new_images as new_images_module
    import volume_reachability

    app, db, ws_id, tmp_path = app_and_db
    root = tmp_path / "shoot"
    _touch_image(str(root / "IMG.JPG"))
    workspace_folders.add_folder(db, str(root), name="shoot")

    walks = {"n": 0}

    def walk(*args, **kwargs):
        walks["n"] += 1
        if walks["n"] == 1:
            return {
                "new_count": 0, "per_root": [], "sample": [],
                "sample_complete": True, "unreachable_roots": [str(root)],
            }
        return {
            "new_count": 1, "per_root": [], "sample": [str(root / "IMG.JPG")],
            "sample_complete": True, "unreachable_roots": [],
        }

    monkeypatch.setattr(new_images_module, "count_new_images_for_workspace", walk)
    invalidated = []
    monkeypatch.setattr(
        volume_reachability, "invalidate_caches",
        lambda: invalidated.append(True),
    )

    client = app.test_client()
    assert _settled_new_images(client)["unreachable_roots"] == [str(root)]
    # Still inside the cache window: no second walk, same offline answer.
    assert _settled_new_images(client)["unreachable_roots"] == [str(root)]
    assert walks["n"] == 1

    resp = client.post("/api/workspaces/active/new-images/recheck")
    assert resp.status_code == 200
    assert resp.get_json() == {"workspace_id": ws_id, "rechecked": True}
    # The volume gate is dropped too — a verdict cached seconds ago would
    # otherwise make the fresh walk skip the same root all over again.
    assert invalidated == [True]

    data = _settled_new_images(client)
    assert data["new_count"] == 1
    assert data["unreachable_roots"] == []
    assert walks["n"] == 2


def test_recheck_clears_the_error_backoff(app_and_db, monkeypatch):
    """A failed walk suppresses retries for 30s. An explicit recheck is the
    user overriding that backoff, so the next poll must actually retry."""
    import new_images as new_images_module

    app, db, ws_id, tmp_path = app_and_db
    root = tmp_path / "shoot"
    _touch_image(str(root / "IMG.JPG"))
    workspace_folders.add_folder(db, str(root), name="shoot")

    walks = {"n": 0}

    def walk(*args, **kwargs):
        walks["n"] += 1
        if walks["n"] == 1:
            raise RuntimeError("disk unreachable")
        return {
            "new_count": 1, "per_root": [], "sample": [str(root / "IMG.JPG")],
            "sample_complete": True, "unreachable_roots": [],
        }

    monkeypatch.setattr(new_images_module, "count_new_images_for_workspace", walk)

    client = app.test_client()
    data = _settled_new_images(client)
    assert data.get("error"), data
    # Backoff holds: the poll right after the failure does not re-walk.
    assert _settled_new_images(client).get("error")
    assert walks["n"] == 1

    client.post("/api/workspaces/active/new-images/recheck")
    data = _settled_new_images(client)
    assert data.get("error") is None
    assert data["new_count"] == 1
    assert walks["n"] == 2


def test_recheck_without_active_workspace_is_a_no_op(app_and_db, monkeypatch):
    from db import Database
    monkeypatch.setattr(Database, "set_active_workspace",
                        lambda self, ws_id: None)

    app, db, ws_id, tmp_path = app_and_db
    client = app.test_client()
    resp = client.post("/api/workspaces/active/new-images/recheck")
    assert resp.status_code == 200
    assert resp.get_json() == {"workspace_id": None, "rechecked": False}


def test_recheck_forgets_a_wedged_root_walk(app_and_db, monkeypatch):
    """An offline answer can come from the walk-side stall watchdog rather
    than a volume probe. That registry is separate, so the recheck has to
    clear it too or the fresh walk reports the same root offline without
    touching the remounted share."""
    import threading

    import new_images as new_images_module

    app, db, ws_id, tmp_path = app_and_db
    root = str(tmp_path / "shoot")
    stalled = {}
    paths = set()
    monkeypatch.setattr(new_images_module, "_STALLED_WALKS", stalled)
    monkeypatch.setattr(new_images_module, "_STALLED_WALK_PATHS", paths)
    monkeypatch.setattr(new_images_module, "_FORGOTTEN_STALLED_WALKS", set())

    release = threading.Event()
    wedged = threading.Thread(target=lambda: release.wait(synchronization_timeout(10)), daemon=True)
    wedged.start()
    stalled[root] = wedged
    paths.add(root)

    try:
        resp = app.test_client().post("/api/workspaces/active/new-images/recheck")
        assert resp.status_code == 200
        assert paths == set()
        assert stalled == {}
        assert wedged in new_images_module._FORGOTTEN_STALLED_WALKS
    finally:
        release.set()
        wedged.join(synchronization_timeout(5))


@pytest.mark.parametrize("job_type", [
    "pipeline", "classify", "precompute-embeddings", "extract-masks", "import", "missing_originals_scan",
])
def test_automatic_discovery_defers_to_processing_then_recovers(app_and_db, job_type):
    import threading
    import time

    app, db, ws_id, tmp_path = app_and_db
    root = tmp_path / "shoot"
    _touch_image(str(root / "IMG.JPG"))
    workspace_folders.add_folder(db, str(root))
    release = threading.Event()
    job_id = app._job_runner.start(job_type, lambda _: release.wait(synchronization_timeout(5)), workspace_id=ws_id)
    client = app.test_client()
    try:
        response = client.get("/api/workspaces/active/new-images").get_json()
        assert response["deferred_reason"] == "foreground_job_active"
        assert not db._new_images_cache.has_inflight(db._db_path, ws_id)
        assert not any(j["type"] == "new_images_walk" for j in app._job_runner.list_jobs())
    finally:
        release.set()
    deadline = time.monotonic() + synchronization_timeout(3)
    while app._job_runner.get(job_id)["status"] == "running" and time.monotonic() < deadline:
        time.sleep(0.01)
    response = client.get("/api/workspaces/active/new-images").get_json()
    assert "deferred_reason" not in response
    assert response.get("new_count") == 1 or response.get("pending")


@pytest.mark.parametrize("snapshot", [False, True])
def test_manual_recheck_bypasses_foreground_job_deferral(app_and_db, snapshot):
    """A recheck triggered by the user's "Check again" click must bypass the
    foreground-job deferral. Without this, a click during a long pipeline
    job would leave the button stuck on "Checking..." for the rest of the
    job while the automatic-poll cadence is applied to a manual action."""
    import threading
    import time

    app, db, ws_id, tmp_path = app_and_db
    root = tmp_path / "shoot"
    _touch_image(str(root / "IMG.JPG"))
    workspace_folders.add_folder(db, str(root))
    release = threading.Event()
    job_id = app._job_runner.start(
        "pipeline", lambda _: release.wait(synchronization_timeout(5)), workspace_id=ws_id,
    )
    client = app.test_client()
    try:
        # Baseline: without the marker the endpoint defers.
        deferred = client.get("/api/workspaces/active/new-images").get_json()
        assert deferred["deferred_reason"] == "foreground_job_active"
        # With manual_recheck=1 the deferral is bypassed and the walk runs.
        url = ("/api/workspaces/active/new-images/snapshot" if snapshot
               else "/api/workspaces/active/new-images?manual_recheck=1")
        request_check = client.post if snapshot else client.get
        response = request_check(url).get_json()
        deadline = time.monotonic() + synchronization_timeout(3)
        while response.get("pending") and time.monotonic() < deadline:
            time.sleep(0.05)
            response = request_check(url).get_json()
        assert "deferred_reason" not in response
        assert response.get("file_count" if snapshot else "new_count") == 1
    finally:
        release.set()
        deadline = time.monotonic() + synchronization_timeout(3)
        while (app._job_runner.get(job_id)["status"] == "running"
               and time.monotonic() < deadline):
            time.sleep(0.01)
