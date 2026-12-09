"""An automatic NAS move that does not finish leaves its photos in Send to NAS."""
import os

import move as move_mod
import pytest
from db import Database
from pending_archives import complete_if_sent, retain_unsent_staging
from services import workspace_folders
from testing.waits import synchronization_timeout
from wait import wait_for_job_via_runner


@pytest.fixture
def staged(tmp_path):
    """A catalog and an import's staging root holding one shoot folder."""
    db_path = str(tmp_path / "vireo.db")
    db = Database(db_path)
    root = tmp_path / "vireo" / "staging" / "import-abc"
    day = root / "Brazil" / "2026" / "2026-12-08"
    day.mkdir(parents=True)
    (day / "DSC_0001.NEF").write_bytes(b"raw")
    target = {
        "id": "photography-ssh", "name": "NAS", "transport": "ssh",
        "mount_path": "/Volumes/Photography/Raw Files",
        "remote_path": "/volume1/Photography/Raw Files",
        "managed_staging_root": str(root), "local_archive_root": str(root),
    }
    yield {"db": db, "db_path": db_path, "root": root, "day": day, "target": target}
    db.close()


def test_retained_staging_appears_in_the_send_to_nas_banner(staged):
    db = staged["db"]
    archive_id = retain_unsent_staging(db, staged["target"], "The automatic move to NAS did not finish: SSH timed out.")
    assert archive_id == "import-abc"
    row = db.pending_archives.get("import-abc")
    # mount_path is a local path, joined with the platform separator like
    # folder_moves does for mounted destinations.
    assert row["destination"] == os.path.join("/Volumes/Photography/Raw Files", "Brazil")
    assert row["staging_destination"] == str(staged["root"] / "Brazil")
    assert row["state"] == "pending"
    assert row["error"] == "The automatic move to NAS did not finish: SSH timed out."
    assert [r["id"] for r in db.pending_archives.open_with_review_collection()] == ["import-abc"]


def test_nothing_is_retained_once_staging_is_gone(staged):
    db = staged["db"]
    target = dict(staged["target"], managed_staging_root=str(staged["root"].parent / "import-gone"))
    assert retain_unsent_staging(db, target, "reason") is None
    assert retain_unsent_staging(db, {"mount_path": "/x"}, "reason") is None
    assert db.pending_archives.open_with_review_collection() == []


def test_a_transfer_closes_when_its_staging_root_is_removed(staged):
    db = staged["db"]
    retain_unsent_staging(db, staged["target"], "reason")
    complete_if_sent(db, str(staged["root"]))
    assert db.pending_archives.get("import-abc")["state"] == "pending"
    (staged["day"] / "DSC_0001.NEF").unlink()
    for path in (staged["day"], staged["day"].parent, staged["root"] / "Brazil", staged["root"]):
        path.rmdir()
    complete_if_sent(db, str(staged["root"]))
    assert db.pending_archives.get("import-abc")["state"] == "complete"
    assert db.pending_archives.open_with_review_collection() == []


def _start_staged_move(staged, runner):
    from services.folder_moves import FolderMoveRequest, FolderMoves, StagedTransfer

    db = staged["db"]
    folder_id = workspace_folders.add_folder(db, str(staged["day"]))
    db.commit()
    moves = FolderMoves(get_runner=lambda: runner, get_db=lambda: db, db_path=staged["db_path"],
                        config={"THUMB_CACHE_DIR": str(staged["root"].parent / "thumbs")},
                        invalidate_missing_originals=lambda *a, **k: None)
    destination = "/Volumes/Photography/Raw Files/Brazil/2026"
    request = FolderMoveRequest(
        folder_id=folder_id, source_path=str(staged["day"]), destination=destination,
        display_dest=destination, resolved_destination=destination + "/2026-12-08",
        merge=True, developed_dir="", keep_visible=True, allow_tracked_merge=True,
    )
    staging = StagedTransfer(managed_staging_root=str(staged["root"]), archive_target=staged["target"])
    return moves.start_job(runner, db.require_workspace_id(), request, staging=staging)


def test_a_failed_chained_move_offers_its_photos_in_send_to_nas(staged, monkeypatch):
    from jobs import JobRunner

    monkeypatch.setattr(move_mod, "move_folder", lambda **kw: {
        "moved": 0, "errors": ["Couldn't probe remote destination via SSH (3 tries)."]})
    runner = JobRunner()
    try:
        job_id = _start_staged_move(staged, runner)
        job = wait_for_job_via_runner(runner, job_id, timeout=synchronization_timeout(10))
    finally:
        runner.shutdown()
    assert job["status"] == "failed"
    assert job["result"]["pending_archive_id"] == "import-abc"
    assert job["result"]["summary"].endswith("use Send to NAS to move them.")
    row = staged["db"].pending_archives.get("import-abc")
    assert row["state"] == "pending"
    assert "Couldn't probe remote destination" in row["error"]
    # The originals stay where the import put them.
    assert (staged["day"] / "DSC_0001.NEF").exists()


def test_a_successful_chained_move_closes_an_earlier_transfer(staged, monkeypatch):
    from jobs import JobRunner

    retain_unsent_staging(staged["db"], staged["target"], "an earlier sibling move failed")

    def moved(**kw):
        os.remove(staged["day"] / "DSC_0001.NEF")
        os.rmdir(staged["day"])
        return {"moved": 1, "errors": []}

    monkeypatch.setattr(move_mod, "move_folder", moved)
    runner = JobRunner()
    try:
        job_id = _start_staged_move(staged, runner)
        job = wait_for_job_via_runner(runner, job_id, timeout=synchronization_timeout(10))
    finally:
        runner.shutdown()
    assert job["status"] == "completed"
    assert "pending_archive_id" not in job["result"]
    assert not staged["root"].exists()
    assert staged["db"].pending_archives.get("import-abc")["state"] == "complete"


def test_a_skipped_chained_move_offers_its_photos_in_send_to_nas(staged):
    from jobs import JobRunner
    from services.pipeline_launch import PipelineChain

    runner = JobRunner()
    chain = PipelineChain(get_runner=lambda: runner, db_path=staged["db_path"], config={},
                          invalidate_missing_originals=lambda: None,
                          enqueue_move_folder_job=lambda *a, **k: pytest.fail("no move expected"))
    try:
        job_id = runner.start("pipeline", lambda job: {"ok": True},
                              workspace_id=staged["db"].require_workspace_id())
        job = wait_for_job_via_runner(runner, job_id, timeout=synchronization_timeout(10))
        chain.chain_after_move(job, {}, {"target": staged["target"], "folders": []},
                               staged["db"].require_workspace_id())
    finally:
        runner.shutdown()
    row = staged["db"].pending_archives.get("import-abc")
    assert row["error"] == "The automatic move to NAS did not run: no folders to move."


def test_a_process_run_cancelled_while_queued_offers_its_photos_in_send_to_nas(staged):
    import threading

    from jobs import SLOT_CAP, JobRunner
    from services.pipeline_launch import PipelineChain

    runner = JobRunner()
    workspace_id = staged["db"].require_workspace_id()
    chain = PipelineChain(get_runner=lambda: runner, db_path=staged["db_path"], config={},
                          invalidate_missing_originals=lambda: None,
                          enqueue_move_folder_job=lambda *a, **k: pytest.fail("no move expected"))
    release = threading.Event()
    started = [threading.Event() for _ in range(SLOT_CAP)]
    try:
        for event in started:
            runner.enqueue_pipeline(
                lambda job, _event=event: (_event.set(), release.wait(synchronization_timeout(60)), {})[2],
                config={}, workspace_id=workspace_id)
        for event in started:
            assert event.wait(synchronization_timeout(10))
        expanded = {"skip_classify": True, "skip_extract_masks": True, "skip_eye_keypoints": True,
                    "skip_regroup": True, "miss_enabled": False, "review_mode": "none"}
        job_id, _, blocker = chain.enqueue_process_job(
            staged["db"], runner, workspace_id, collection_id=1, process_id=1, expanded=expanded,
            after_move={"target": staged["target"], "folders": [{"folder_id": 1, "subpath": "Brazil"}]})
        assert blocker is None
        assert runner.get(job_id)["status"] == "queued"
        assert staged["db"].pending_archives.get("import-abc") is None

        assert runner.cancel_job(job_id)
    finally:
        release.set()
        runner.shutdown()
    row = staged["db"].pending_archives.get("import-abc")
    assert row["state"] == "pending"
    assert row["error"] == (
        "The automatic move to NAS did not run: processing was cancelled before it started.")


def test_a_move_cancelled_at_its_first_checkpoint_offers_its_photos_in_send_to_nas(staged, monkeypatch):
    from job_runner.work_control import JobCancelled
    from jobs import JobRunner
    from services import folder_moves

    class CancelledAtStart:
        def __init__(self, runner, job_id, *args, **kwargs):
            pass

        def checkpoint(self):
            raise JobCancelled()

    monkeypatch.setattr(folder_moves, "WorkControl", CancelledAtStart)
    monkeypatch.setattr(move_mod, "move_folder", lambda **kw: pytest.fail("no move expected"))
    runner = JobRunner()
    try:
        job_id = _start_staged_move(staged, runner)
        wait_for_job_via_runner(runner, job_id, timeout=synchronization_timeout(10))
    finally:
        runner.shutdown()
    row = staged["db"].pending_archives.get("import-abc")
    assert row["state"] == "pending"
    assert row["error"] == "The automatic move to NAS was cancelled before it started."
    assert (staged["day"] / "DSC_0001.NEF").exists()
