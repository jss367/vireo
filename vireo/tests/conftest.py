import json
import os
import shutil
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
# Also expose the tests directory itself so test files can import shared
# helpers (e.g. `from wait import wait_for_job_via_client`).
sys.path.insert(0, os.path.dirname(__file__))

import config  # noqa: F401  (installs the settings provider the Database reads)
import pytest
from db import Database
from PIL import Image
from services import keyword_tagging, photo_ingest, workspace_folders


@pytest.fixture
def photo_share(monkeypatch):
    """Treat the test photos as one independently disconnectable NAS."""
    import volume_reachability

    class Share:
        online = True
        probes = 0
        now = 0.0

        def probe(self, root, **kwargs):
            self.probes += 1
            return self.online

    share = Share()
    monkeypatch.setattr(volume_reachability, "mount_root_candidates_checked", lambda path: (["/share"], True))
    gate = volume_reachability.VolumeReachability(probe=share.probe, clock=lambda: share.now)
    monkeypatch.setattr(volume_reachability, "photo_sources", gate)
    return share


@pytest.fixture
def custom_model_dir(tmp_path):
    """Local model with a real preprocessing config and stub encoder files."""
    folder = tmp_path / "Custom model"
    folder.mkdir()
    (folder / "config.json").write_text(json.dumps({
        "input_size": [3, 224, 224], "mean": [0.5] * 3, "std": [0.25] * 3,
    }))
    for filename in ("image_encoder.onnx", "text_encoder.onnx", "tokenizer.json"):
        (folder / filename).write_bytes(b"stub")
    return folder


@pytest.fixture(autouse=True)
def _expanduser_prefers_test_home(monkeypatch):
    """Make HOME-based tests portable to Windows.

    Windows normally resolves ``~`` from USERPROFILE, while this suite uses
    HOME to isolate app state. Read HOME dynamically so per-test monkeypatches
    are honored after fixture setup.
    """
    # HOME redirection must also isolate native storage on Windows and Linux.
    # Tests of overrides set their own values after this fixture runs.
    for name in ("LOCALAPPDATA", "XDG_DATA_HOME", "XDG_CACHE_HOME"):
        monkeypatch.delenv(name, raising=False)
    real_expanduser = os.path.expanduser

    def expanduser(path):
        if isinstance(path, bytes):
            if path == b"~" or path.startswith((b"~/", b"~\\")):
                home = os.environ.get("HOME")
                if home:
                    return os.fsencode(home) + path[1:]
        elif path == "~" or path.startswith(("~/", "~\\")):
            home = os.environ.get("HOME")
            if home:
                return home + path[1:]
        return real_expanduser(path)

    monkeypatch.setattr(os.path, "expanduser", expanduser)


_REAL_DISK_USAGE = shutil.disk_usage


@pytest.fixture(autouse=True)
def _ample_free_disk(monkeypatch):
    """Report ample free space unless a test fakes its own.

    Work Locally, managed imports and staging refuse to start without room
    for the copy plus a reserve of up to tens of GB, measured with
    ``shutil.disk_usage``. Left real, every such test failed whenever the
    machine running it was low on space (145 of them below ~20 GB free). A
    test about low-space handling patches ``disk_usage`` itself, which
    overrides this.
    """
    def disk_usage(path):
        real = _REAL_DISK_USAGE(path)  # still raises for a missing path
        total = max(real.total, 4 * 1024**4)
        free = max(real.free, total // 2)
        return type(real)(total, total - free, free)

    monkeypatch.setattr(shutil, "disk_usage", disk_usage)


@pytest.fixture(autouse=True)
def _disable_startup_backfill_timers(monkeypatch):
    """Keep deferred startup maintenance from leaking into later tests.

    Thumbnail-path backfill and other startup tasks can otherwise run against
    stale test databases after their owning test has finished. Tests for these
    paths invoke their kickoff directly or explicitly enable startup timers.
    """
    monkeypatch.setenv("VIREO_DISABLE_STARTUP_BACKFILL_TIMERS", "1")
    monkeypatch.setenv("VIREO_DISABLE_BROWSER_AUTH", "1")
    # Import-route tests exercise ingest behavior independently of the
    # desktop dependency preflight. Tests for the preflight explicitly turn
    # this back on through app.config.
    monkeypatch.setenv("VIREO_REQUIRE_EXIFTOOL_FOR_IMPORT", "0")


@pytest.fixture(autouse=True)
def _shutdown_created_job_runners(monkeypatch):
    """Keep background jobs inside the test that created them.

    Tests build apps through many local helpers, so relying on every caller to
    remember a teardown call has repeatedly let a worker survive into the next
    test's tmp_path and process-wide monkeypatches. Track JobRunner construction
    centrally and make leaked work fail its owner instead of poisoning a later
    assertion.

    The same tracking holds every job type to a JSON-safe job dict: see
    ``job_json.py``.
    """
    import job_json
    import jobs as jobs_module
    from job_runner import checkpoints
    from jobs import JobRunner

    created = []
    original_init = JobRunner.__init__

    def tracked_init(runner, *args, **kwargs):
        original_init(runner, *args, **kwargs)
        created.append(runner)

    monkeypatch.setattr(JobRunner, "__init__", tracked_init)
    # Every snapshot ``get()``, ``list_jobs()`` and the checkpoint timer take
    # is what /api/jobs and /api/jobs/<id> jsonify: record any value JSON
    # cannot encode (see ``job_json.py``) and fail the test below.
    unsafe_snapshots = job_json.VIOLATIONS
    unsafe_snapshots.clear()
    original_snapshot = jobs_module.snapshot_job

    def checked_snapshot(job):
        snap = original_snapshot(job)
        job_json.record_unsafe_snapshot(snap)
        return snap

    monkeypatch.setattr(jobs_module, "snapshot_job", checked_snapshot)
    monkeypatch.setattr(checkpoints, "snapshot_job", checked_snapshot)
    yield

    leaked = []
    shutdown_failures = 0
    for runner in reversed(created):
        # Windows CI runners can stretch _persist_job's SQLite retries past
        # a five-second budget when a worker enters its finally block just
        # as the test releases the fixture. Give the shutdown enough slack
        # that a legitimately-completing worker can drain, but keep it
        # short enough that an actually leaked job still fails the test.
        if runner.shutdown(timeout=30.0):
            continue
        shutdown_failures += 1
        leaked.extend(
            thread.name
            for thread in runner._workers.threads
            if thread.is_alive()
        )
    if shutdown_failures:
        parts = [f"{shutdown_failures} JobRunner(s) reported unsuccessful shutdown"]
        if leaked:
            parts.append(
                "workers still alive: " + ", ".join(sorted(leaked))
            )
        pytest.fail("background JobRunner shutdown failed: " + "; ".join(parts))
    # A finished job stays in memory, and in every /api/jobs poll, until it
    # is pruned, so its final dict must encode too even if nothing polled.
    for runner in created:
        with runner._lock:
            for job in list(runner._jobs.values()):
                checked_snapshot(job)
    if unsafe_snapshots:
        pytest.fail(
            "a job dict holds values JSON cannot encode, so /api/jobs would "
            "answer 500 while the job is in memory: "
            + "; ".join(dict.fromkeys(unsafe_snapshots))
        )


@pytest.fixture(autouse=True)
def _detach_leaked_file_log_handlers():
    """Keep ``app.main()``'s file handler out of the rest of the worker.

    ``main()`` attaches a RotatingFileHandler for ``~/.vireo/vireo.log`` to
    the root logger. A test that runs ``main()`` without stubbing
    ``_setup_file_logging`` leaves that handler on the root logger, so every
    later test on the same xdist worker writes its log output into the
    user's real log. Detach it and fail the test that attached it.
    """
    import logging

    root = logging.getLogger()
    before = list(root.handlers)
    yield
    leaked = [
        h for h in root.handlers
        if h not in before and getattr(h, "_vireo_file_handler", False)
    ]
    for handler in leaked:
        root.removeHandler(handler)
        handler.close()
    if leaked:
        paths = ", ".join(getattr(h, "baseFilename", "?") for h in leaked)
        pytest.fail(
            "test left Vireo's file log handler on the root logger ("
            + paths + "); stub app._setup_file_logging before calling main()"
        )


@pytest.fixture(autouse=True)
def _reset_model_cache():
    """Drop the process-wide ModelCache between tests.

    The cache is keyed by (model_id, fingerprint, ...) so a monkeypatched
    ``Classifier`` stub from one test would otherwise be served to the
    next test that reuses the same model id. Reset is cheap and only
    affects tests; production keeps the singleton for the process lifetime.
    """
    from model_cache import reset_default_cache_for_tests
    reset_default_cache_for_tests()
    yield
    reset_default_cache_for_tests()


@pytest.fixture(autouse=True)
def _restore_global_config_paths():
    """Snapshot/restore ``config.CONFIG_PATH`` (and ``models``' equivalents)
    around every test so a leak from a fixture that direct-assigns these
    module attributes (instead of using ``monkeypatch.setattr``) can't make
    a later test read a stale tmp_path config and flake.

    Concrete failure this prevents: ``test_scanner.py`` working-copy tests
    call ``scanner.scan`` → ``cfg.load()``. If a prior test on the same
    xdist worker left ``cfg.CONFIG_PATH`` pointing at a tmp file containing
    ``working_copy_max_size: 1000``, those tests' 3000×2000 JPEG fixture
    becomes a working-copy candidate and the assertion flips.
    """
    import config as cfg
    try:
        import models
    except ImportError:  # pragma: no cover - models import side-effects vary
        models = None

    original_cfg = cfg.CONFIG_PATH
    original_models_cfg = getattr(models, "CONFIG_PATH", None) if models else None
    original_models_dir = getattr(models, "DEFAULT_MODELS_DIR", None) if models else None

    yield

    cfg.CONFIG_PATH = original_cfg
    if models is not None:
        if original_models_cfg is not None:
            models.CONFIG_PATH = original_models_cfg
        if original_models_dir is not None:
            models.DEFAULT_MODELS_DIR = original_models_dir


@pytest.fixture(autouse=True)
def _isolate_huggingface_cache(tmp_path, monkeypatch):
    """Point the Hugging Face hub cache at an empty per-test directory.

    ``services.hf_cache`` deletes files under ``huggingface_cache_dir()``,
    and ``model_removal.remove_model`` / the pipeline model delete call it. A test
    that exercises those without patching ``HOME`` (most of ``test_models.py``)
    would otherwise purge the developer's real ``~/.cache/huggingface/hub``;
    that happened once, costing a 570 MB model download. A test that wants
    its own cache sets ``HF_HUB_CACHE`` itself with ``monkeypatch``, which
    wins over this fixture.
    """
    monkeypatch.setenv("HF_HUB_CACHE", str(tmp_path / "hf-hub-cache"))


@pytest.fixture
def db(tmp_path):
    """Return a Database backed by a temp file."""
    d = Database(str(tmp_path / "test.db"))
    yield d
    d.close()


@pytest.fixture
def fake_trash():
    """A ``FakeTrash`` (``vireo/tests/fake_trash.py``).

    A test that asks for it next to ``app_and_db`` gets an app built around
    it, so the delete routes and ``PhotoDeletion`` call this object.
    """
    from fake_trash import FakeTrash

    return FakeTrash()


@pytest.fixture
def app_and_db(tmp_path, monkeypatch, request):
    """Create a test app with sample data.

    The app holds the test's ``fake_trash`` when the test asks for one, and
    the real ``TrashService`` otherwise.
    """
    from db import Database
    monkeypatch.setenv("HOME", str(tmp_path))
    import classifier
    import config as cfg
    import labels
    import models
    import taxonomy
    from app import create_app

    monkeypatch.setattr(cfg, "CONFIG_PATH", str(tmp_path / "config.json"))
    monkeypatch.setattr(labels, "LABELS_DIR", str(tmp_path / "labels"))
    monkeypatch.setattr(taxonomy, "TAXONOMY_JSON_PATH", str(tmp_path / "taxonomy.json"))
    # Like the model paths below, this is resolved before HOME is patched.
    # Storage totals must not see another xdist worker's embedding writes.
    monkeypatch.setattr(
        classifier, "CACHE_DIR", str(tmp_path / "embedding_cache"),
    )
    # `models.DEFAULT_MODELS_DIR` and `models.CONFIG_PATH` are resolved
    # at import time from the real `~`. Redirect them so tests don't see
    # the developer's locally-downloaded weights and don't write to the
    # real `~/.vireo/models.json`.
    monkeypatch.setattr(
        models, "DEFAULT_MODELS_DIR", str(tmp_path / "vireo-models"),
    )
    monkeypatch.setattr(
        models, "CONFIG_PATH", str(tmp_path / "models.json"),
    )

    db_path = str(tmp_path / "test.db")
    thumb_dir = str(tmp_path / "thumbs")
    os.makedirs(thumb_dir)

    db = Database(db_path)
    ws_id = db.catalog_key
    db.commit()
    db.verify_catalog_key(ws_id)
    fid = workspace_folders.add_folder(db, '/photos/2024', name='2024')
    fid2 = workspace_folders.add_folder(db, '/photos/2024/January', name='January', parent_id=fid)

    p1 = photo_ingest.add_photo(db, folder_id=fid, filename='bird1.jpg', extension='.jpg',
                      file_size=1000, file_mtime=1.0, timestamp='2024-01-15T10:00:00')
    p2 = photo_ingest.add_photo(db, folder_id=fid2, filename='bird2.jpg', extension='.jpg',
                      file_size=2000, file_mtime=2.0, timestamp='2024-01-20T14:00:00')
    p3 = photo_ingest.add_photo(db, folder_id=fid, filename='bird3.jpg', extension='.jpg',
                      file_size=3000, file_mtime=3.0, timestamp='2024-06-10T09:00:00')

    db.photo_review.set_rating(p1, 3)
    db.commit()
    db.photo_review.set_rating(p3, 5)
    db.commit()

    k1 = db.keywords.add('Cardinal')
    k2 = db.keywords.add('Sparrow')
    keyword_tagging.tag_photo(db, p1, k1)
    keyword_tagging.tag_photo(db, p2, k2)
    db.commit()

    for pid in [p1, p2, p3]:
        Image.new('RGB', (100, 100)).save(os.path.join(thumb_dir, f"{pid}.jpg"))

    trash = request.getfixturevalue("fake_trash") if "fake_trash" in request.fixturenames else None
    app = create_app(db_path=db_path, thumb_cache_dir=thumb_dir, api_token="test-token-123", trash=trash)
    # Source/fallback tests monkeypatch the renderer in this interpreter.
    app.config["EDIT_PREVIEW_IN_PROCESS"] = True
    yield app, db
    # Windows CI runners can stretch _persist_job's SQLite retries past a
    # tight teardown budget when a worker enters its finally block just as
    # the test releases the fixture. Give the shutdown enough slack that a
    # legitimately-completing worker can drain without racing teardown.
    jobs_stopped = app._cleanup_app_resources(job_timeout=30.0)
    db.close()
    if not jobs_stopped:
        pytest.fail("app background jobs did not stop during fixture teardown")


@pytest.fixture
def client_with_photo(tmp_path, monkeypatch):
    """Flask test client with one real photo whose source file exists.

    Returns (app, db, photo_id). Use for preview/LRU tests that need
    serve_photo_preview to actually generate a preview file.
    """
    monkeypatch.setenv("HOME", str(tmp_path))
    import config as cfg
    import models
    from app import create_app
    from db import Database

    monkeypatch.setattr(cfg, "CONFIG_PATH", str(tmp_path / "config.json"))
    monkeypatch.setattr(
        models, "DEFAULT_MODELS_DIR", str(tmp_path / "vireo-models"),
    )
    monkeypatch.setattr(
        models, "CONFIG_PATH", str(tmp_path / "models.json"),
    )

    photos_dir = tmp_path / "photos"
    photos_dir.mkdir()
    src = photos_dir / "test.jpg"
    Image.new("RGB", (800, 600), (180, 90, 40)).save(str(src), "JPEG", quality=85)

    vireo_dir = tmp_path / "vireo"
    vireo_dir.mkdir()
    thumb_dir = vireo_dir / "thumbnails"
    thumb_dir.mkdir()
    db_path = str(vireo_dir / "vireo.db")

    db = Database(db_path)
    ws_id = db.catalog_key
    db.commit()
    db.verify_catalog_key(ws_id)
    fid = workspace_folders.add_folder(db, str(photos_dir), name="photos")
    pid = photo_ingest.add_photo(
        db, folder_id=fid, filename="test.jpg", extension=".jpg",
        file_size=os.path.getsize(src),
        file_mtime=os.path.getmtime(src),
        width=800, height=600,
    )

    app = create_app(db_path=db_path, thumb_cache_dir=str(thumb_dir), api_token="test-token-123")
    # These tests patch source selection/decoding in the parent interpreter.
    # Process-worker integration tests explicitly turn this seam off.
    app.config["EDIT_PREVIEW_IN_PROCESS"] = True
    yield app, db, pid
    # Match app_and_db's more generous teardown budget so slow Windows CI
    # runners don't flag a legitimately-completing worker as a leak.
    jobs_stopped = app._cleanup_app_resources(job_timeout=30.0)
    db.close()
    if not jobs_stopped:
        pytest.fail("app background jobs did not stop during fixture teardown")


@pytest.fixture
def simulated_capture_verifier(monkeypatch):
    """For argv tests whose fake ExifTool does not actually write files.

    The verification tests use real backup pairs and the real verifier.
    """
    import capture_time
    import capture_time_verification as verification

    class Simulated(verification.VerifiedFile):
        def check_paths(self):
            """No backup was written."""

    def simulate(exiftool, source, shift):
        if source.path.endswith(".xmp"):
            tags = source.fields
        else:
            tags = capture_time.extract_metadata([source.path])[source.path]["EXIF"]
        return Simulated(
            original=source, original_identity=(), corrected_identity=(), corrected_hash=source.digest,
            before_time="2026-05-22T20:00:00", before_offset=None,
            after_time=capture_time._timestamp_from_exif_group(tags), after_offset=tags.get("OffsetTimeOriginal"),
        )

    def preflight(exe, path, *args):
        fields = {}
        if path.endswith(".xmp"):
            fields = {"DateTimeOriginal": "2026:05:22 17:07:23", "OffsetTimeOriginal": "-10:00"}
        return verification.Original(path, verification._digest(path), fields)

    monkeypatch.setattr(verification, "preflight", preflight)
    monkeypatch.setattr(verification, "verify", simulate)
    monkeypatch.setattr(verification, "remove_verified_backups", lambda files, cancel: (len(files), None))
