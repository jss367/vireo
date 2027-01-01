"""A request never waits on a network volume that is connected but not answering.

Each ``stat`` on such a volume waits out the filesystem's timeout, about a
minute on macOS. The routes here ask ``volume_reachability`` before their
first filesystem call, so they answer after one bounded probe.
"""

import os
import sys
import types

import pytest
import volume_reachability
from PIL import Image
from services import workspace_folders

pytestmark = pytest.mark.skipif(
    sys.platform == "win32",
    reason="Windows exposes no mount table here, so the gate never fires",
)

STALLED = "/Volumes/Stalled"
UNMOUNTED = "/Volumes/Away"


MOUNTED = {STALLED, "/Volumes/Slow", "/mnt/NAS"}
ANSWERING = {"/Volumes/Slow"}


def _candidates(path):
    """Mount roots for the test paths, as the resolver reports them."""
    if isinstance(path, str) and (path == "/mnt/archive" or path.startswith("/mnt/archive/")):
        return ["/mnt/archive", "/mnt/NAS"], True
    for root in (STALLED, UNMOUNTED, "/Volumes/Slow"):
        if path == root or path.startswith(root + "/"):
            return [root], True
    return [], True


@pytest.fixture
def probes(monkeypatch):
    """Roots the stall check probed, in order. Only ``ANSWERING`` roots answer."""
    probed = []

    def probe(root):
        probed.append(root)
        return root in ANSWERING

    monkeypatch.setattr(volume_reachability, "mount_root_candidates_checked", _candidates)
    monkeypatch.setattr(volume_reachability, "_system_mount_roots", lambda **kwargs: set(MOUNTED))
    monkeypatch.setattr(
        volume_reachability, "_stall_probe",
        volume_reachability.VolumeReachability(probe=probe),
    )
    monkeypatch.setattr(volume_reachability, "_shared", volume_reachability.VolumeReachability(probe=probe))
    return probed


@pytest.fixture
def touched(monkeypatch, probes):
    """Paths on the stalled volume that reached a filesystem call.

    ``STALLED`` is in the mount table and ``UNMOUNTED`` is not, so only the
    first would hold a request. A test asserts this list stays empty.
    """
    seen = []
    for name in ("isdir", "exists", "realpath", "lexists"):
        real = getattr(os.path, name)

        def recording(path, *args, _real=real, _name=name, **kwargs):
            if str(path).startswith(STALLED):
                seen.append((_name, str(path)))
            return _real(path, *args, **kwargs)

        monkeypatch.setattr(os.path, name, recording)
    return seen


def _assert_not_responding(response):
    assert response.status_code == 503, response.get_json()
    assert response.get_json()["error"] == (
        f"The volume {STALLED} is connected but not responding. "
        "Reconnect or eject it, then try again."
    )


def test_a_mounted_volume_that_fails_its_probe_is_stalled(touched):
    assert volume_reachability.stalled_mount_root(f"{STALLED}/Raw/2026") == STALLED
    assert not volume_reachability.isdir_without_stalling(f"{STALLED}/Raw/2026")
    assert not volume_reachability.exists_without_stalling(f"{STALLED}/Raw/2026")
    assert touched == []


def test_a_volume_that_is_not_mounted_is_not_stalled(probes):
    assert volume_reachability.stalled_mount_root(f"{UNMOUNTED}/Raw") is None
    assert volume_reachability.stalled_volume_message(f"{UNMOUNTED}/Raw") is None
    assert probes == []


def test_a_slow_volume_a_walk_reported_offline_is_not_stalled(probes):
    """A walk that made no progress for a minute marks the shared gate offline.

    The volume still answers its own probe, so a request must not be refused.
    """
    volume_reachability.get_shared().mark_offline("/Volumes/Slow")
    assert volume_reachability.get_shared().check("/Volumes/Slow/Raw") == ("/Volumes/Slow", False)
    assert volume_reachability.stalled_mount_root("/Volumes/Slow/Raw") is None


def test_a_stalled_volume_reached_through_a_symlink_is_stalled(probes):
    assert volume_reachability.stalled_mount_root("/mnt/archive/Raw") == "/mnt/NAS"
    assert probes == ["/mnt/NAS"]


def test_one_probe_answers_for_every_folder_on_the_volume(probes):
    for number in range(50):
        assert volume_reachability.stalled_mount_root(f"{STALLED}/Raw/{number}") == STALLED
    assert probes == [STALLED]


def test_a_prefix_that_could_not_be_inspected_in_time_is_stalled(probes, monkeypatch):
    monkeypatch.setattr(
        volume_reachability, "mount_root_candidates_checked", lambda path: ([STALLED], False),
    )
    assert volume_reachability.stalled_mount_root(f"{STALLED}/Raw") == STALLED
    assert probes == []


def test_asking_to_check_again_drops_the_stall_verdict(probes, monkeypatch):
    monkeypatch.setattr(volume_reachability, "_forget_wedged_probes", lambda: None)
    assert volume_reachability.stalled_mount_root(f"{STALLED}/Raw") == STALLED
    volume_reachability.invalidate_caches()
    assert volume_reachability.stalled_mount_root(f"{STALLED}/Raw") == STALLED
    assert probes == [STALLED, STALLED]


def test_a_local_folder_gets_its_ordinary_answer(touched, tmp_path):
    assert volume_reachability.stalled_mount_root(str(tmp_path)) is None
    assert volume_reachability.isdir_without_stalling(str(tmp_path))
    assert not volume_reachability.exists_without_stalling(str(tmp_path / "absent"))


def test_a_value_that_is_not_a_path_is_left_to_the_callers_own_check(touched):
    assert volume_reachability.stalled_mount_root(123) is None
    assert volume_reachability.stalled_volume_message(None, ["x"]) is None


def test_the_message_names_the_first_stalled_volume(touched, tmp_path):
    message = volume_reachability.stalled_volume_message(str(tmp_path), f"{STALLED}/Raw")
    assert message is not None
    assert STALLED in message


def test_rescan_of_a_folder_on_a_stalled_volume_answers_at_once(app_and_db, touched):
    app, db = app_and_db
    folder_id = workspace_folders.add_folder(db, f"{STALLED}/Raw", name="Raw")
    with app.test_client() as client:
        _assert_not_responding(client.post(f"/api/folders/{folder_id}/rescan", json={}))
    assert touched == []
    assert app._job_runner.list_jobs() == []


def test_relocate_to_a_stalled_volume_answers_at_once(app_and_db, touched):
    app, db = app_and_db
    folder_id = db.folders.tree()[0]["id"]
    with app.test_client() as client:
        _assert_not_responding(
            client.post(f"/api/folders/{folder_id}/relocate", json={"path": f"{STALLED}/Raw"}),
        )
    assert touched == []
    assert db.folders.get(folder_id)["path"] == "/photos/2024"


def test_scan_of_a_stalled_volume_is_refused_with_the_reason(app_and_db, touched):
    app, _ = app_and_db
    with app.test_client() as client:
        response = client.post("/api/jobs/scan", json={"root": f"{STALLED}/Raw"})
    assert response.status_code == 400, response.get_json()
    assert "not responding" in response.get_json()["error"]
    assert touched == []


def test_import_from_a_stalled_source_answers_at_once(app_and_db, touched, tmp_path):
    app, _ = app_and_db
    with app.test_client() as client:
        _assert_not_responding(client.post("/api/jobs/import-photos", json={
            "sources": [f"{STALLED}/DCIM"], "destination": str(tmp_path / "archive"),
            "after_import": None, "allow_missing_exiftool": True,
        }))
    assert touched == []


def _card(tmp_path):
    card = tmp_path / "card"
    card.mkdir()
    Image.new("RGB", (16, 16), "red").save(str(card / "DSC_0001.jpg"))
    return str(card)


def test_import_to_a_stalled_destination_answers_at_once(app_and_db, touched, tmp_path):
    app, _ = app_and_db
    with app.test_client() as client:
        _assert_not_responding(client.post("/api/jobs/import-photos", json={
            "sources": [_card(tmp_path)], "destination": f"{STALLED}/Raw",
            "after_import": None, "allow_missing_exiftool": True,
        }))
    assert touched == []
    assert app._job_runner.list_jobs() == []


def test_import_is_not_refused_for_a_destination_volume_that_is_not_mounted(
    app_and_db, touched, tmp_path, monkeypatch,
):
    """Paths on an unmounted volume fail at once, so the request goes on as before."""
    from services import import_photos

    app, _ = app_and_db
    reached = []

    def stop_after_the_destination_check(self):
        reached.append(self.destination)
        return import_photos.ImportFailure("stopped by the test", 418)

    monkeypatch.setattr(
        import_photos._ImportPhotosRequest, "preflight_local_copy_conflict",
        stop_after_the_destination_check,
    )
    with app.test_client() as client:
        response = client.post("/api/jobs/import-photos", json={
            "sources": [_card(tmp_path)], "destination": f"{UNMOUNTED}/Raw",
            "after_import": None, "allow_missing_exiftool": True,
        })
    assert response.status_code == 418, response.get_json()
    assert reached == [f"{UNMOUNTED}/Raw"]


def test_import_readiness_leaves_out_a_root_on_a_stalled_volume(app_and_db, touched, tmp_path):
    app, db = app_and_db
    present = tmp_path / "present"
    present.mkdir()
    workspace_folders.add_folder(db, str(present), name="present")
    workspace_folders.add_folder(db, f"{STALLED}/Raw", name="Raw")
    with app.test_client() as client:
        response = client.get("/api/import/readiness")
    assert response.status_code == 200, response.get_json()
    assert response.get_json()["reachable_root_count"] == 1
    assert touched == []


def test_move_preflight_to_a_stalled_volume_answers_at_once(app_and_db, touched):
    app, db = app_and_db
    with app.test_client() as client:
        _assert_not_responding(client.post("/api/move-folder/preflight", json={
            "folder_id": db.folders.tree()[0]["id"], "destination": f"{STALLED}/Archive",
        }))
    assert touched == []


def test_folder_check_marks_a_stalled_folder_missing_without_reading_it(app_and_db, touched):
    app, db = app_and_db
    folder_id = workspace_folders.add_folder(db, f"{STALLED}/Raw", name="Raw")
    assert db.folders.get(folder_id)["status"] == "ok"
    with app.test_client() as client:
        response = client.post("/api/folders/check-health")
    assert response.status_code == 200, response.get_json()
    db.rollback()
    assert db.folders.get(folder_id)["status"] == "missing"
    assert touched == []


@pytest.fixture
def slow_answers(monkeypatch, probes):
    """Answers a stalled volume gives to the patient probe, in order; the last one repeats.

    Time moves only when a probe or a wait spends it, so no test sleeps.
    """
    now = [1000.0]
    answers = [False]

    def probe(root, timeout):
        assert root == STALLED
        answer = answers.pop(0) if len(answers) > 1 else answers[0]
        now[0] += 1.0 if answer else 10.0
        return answer

    monkeypatch.setattr(volume_reachability, "probe_root", probe)
    clock = types.SimpleNamespace(
        monotonic=lambda: now[0], sleep=lambda seconds: now.__setitem__(0, now[0] + seconds))
    monkeypatch.setattr(volume_reachability, "time", clock)
    return types.SimpleNamespace(answers=answers, now=now)


def test_a_busy_volume_that_answers_late_keeps_its_folders(slow_answers, monkeypatch):
    slow_answers.answers[:] = [False, True]
    monkeypatch.setattr(os.path, "exists", lambda path: not path.endswith("gone"))
    exists = volume_reachability.patient_exists(60)
    assert exists(f"{STALLED}/Raw/2026")
    assert not exists(f"{STALLED}/Raw/gone")


def test_a_dead_volume_is_waited_for_once_in_a_pass(slow_answers, touched):
    exists = volume_reachability.patient_exists(60)
    assert not exists(f"{STALLED}/Raw/1")
    waited = slow_answers.now[0]
    assert 1060.0 <= waited <= 1070.0
    assert not any(exists(f"{STALLED}/Raw/{number}") for number in range(2, 200))
    assert slow_answers.now[0] == waited
    assert touched == []


def test_a_volume_that_drops_during_the_pass_is_noticed(slow_answers, monkeypatch):
    slow_answers.answers[:] = [True, False]
    monkeypatch.setattr(os.path, "exists", lambda path: True)
    exists = volume_reachability.patient_exists(60)
    assert exists(f"{STALLED}/Raw/1")
    slow_answers.now[0] += 61
    assert not exists(f"{STALLED}/Raw/2")


def test_waiting_for_a_busy_volume_can_be_stopped(slow_answers):
    def stop():
        raise InterruptedError

    with pytest.raises(InterruptedError):
        volume_reachability.patient_exists(60, stop)(f"{STALLED}/Raw")


def test_the_automatic_folder_check_keeps_folders_on_a_busy_volume(app_and_db, slow_answers, monkeypatch):
    _app, db = app_and_db
    folder_id = workspace_folders.add_folder(db, f"{STALLED}/Raw", name="Raw")
    real = os.path.exists
    monkeypatch.setattr(os.path, "exists", lambda path: str(path).startswith(STALLED) or real(path))
    slow_answers.answers[:] = [False, True]
    workspace_folders.check_folder_health(db, patience=60)
    assert db.folders.get(folder_id)["status"] == "ok"
    slow_answers.answers[:] = [False]
    slow_answers.now[0] += 120
    workspace_folders.check_folder_health(db, patience=60)
    assert db.folders.get(folder_id)["status"] == "missing"
