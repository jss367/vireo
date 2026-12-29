"""Suggested edits: preparing, reading, accepting and discarding them."""

import io
import json
import os

import numpy as np
import pytest
from library_setup import unlink_library_folders
from PIL import Image
from services import edit_suggestions
from wait import wait_for_job_via_client

BIRD = {"box": {"x": .4, "y": .4, "w": .2, "h": .2}, "confidence": .9, "category": "animal"}


def _media_dir(app):
    from app_paths import media_root

    return media_root(app.config["THUMB_CACHE_DIR"])


@pytest.fixture
def pick(client_with_photo):
    """A flagged photo with tonal range, a located bird and room for a crop."""
    app, db, pid = client_with_photo
    photo = db.photos.get(pid)
    folder = db.folders.get(photo["folder_id"])
    ramp = np.linspace(20, 150, 800, dtype=np.uint8)
    pixels = np.stack([np.tile(ramp, (600, 1))] * 3, axis=-1)
    Image.fromarray(pixels).save(os.path.join(folder["path"], photo["filename"]), "JPEG", quality=90)
    db.conn.execute("UPDATE photos SET width = 6000, height = 4500, flag = 'flagged' WHERE id = ?", (pid,))
    db.detections.save(pid, [BIRD], detector_model="MDV6")
    db.commit()
    return app, db, pid


def _status(client, pid, **body):
    response = client.post("/api/edit-suggestions/status", json={"photo_ids": [pid], **body})
    assert response.status_code == 200
    status = response.get_json()
    # The workspace's "Suggested edits per species" setting, default 3.
    assert status.pop("top_per_species") == 3
    return status


def test_status_reports_a_pick_without_a_suggestion_and_starts_nothing(pick):
    app, db, pid = pick
    status = _status(app.test_client(), pid)
    assert status == {"photos": {}, "missing": [pid], "job": None}
    assert db.edit_suggestions.get(pid) is None


def test_only_picks_highlights_and_top_candidates_are_wanted(pick):
    app, db, pid = pick
    client = app.test_client()
    db.conn.execute("UPDATE photos SET flag = 'none' WHERE id = ?", (pid,))
    db.commit()
    assert _status(client, pid)["missing"] == []
    assert _status(client, pid, top_ids=[pid])["missing"] == [pid]
    db.conn.execute("UPDATE photos SET flag = 'rejected' WHERE id = ?", (pid,))
    db.commit()
    assert _status(client, pid, top_ids=[pid])["missing"] == []


def test_prepared_suggestion_is_shown_and_its_image_served(pick):
    app, db, pid = pick
    client = app.test_client()
    assert edit_suggestions.prepare_photo(db, pid, _media_dir(app)) == "ready"

    status = _status(client, pid)
    entry = status["photos"][str(pid)]
    assert status["missing"] == [] and entry["status"] == "open"
    assert entry["summary"] and entry["has_adjustments"]
    assert entry["crop"] and entry["crop_aspect"] in ("3:2", "4:5")
    image = client.get(entry["image"])
    assert image.status_code == 200 and image.mimetype == "image/jpeg"
    # The stored image is the adjusted full frame; the crop is drawn on it.
    with Image.open(edit_suggestions.image_path(_media_dir(app), pid, entry["revision"])) as stored:
        assert stored.size == (800, 600)
    # ``cropped=1`` serves the proposed frame cut out of that image.
    cropped = client.get(entry["image"] + "&cropped=1")
    with Image.open(io.BytesIO(cropped.data)) as cut:
        assert cut.size == pytest.approx((entry["crop"]["w"] * 800, entry["crop"]["h"] * 600), abs=1)
    assert client.get(f"/api/edit-suggestions/{pid}/image?revision=other").status_code == 404
    # Nothing is the photo's edit yet, and a second pass has nothing to do.
    assert db.get_photo_edit_recipe(pid) is None
    assert edit_suggestions.prepare_photo(db, pid, _media_dir(app)) == "skipped"


def test_accept_saves_the_edit_as_one_undo_step(pick):
    app, db, pid = pick
    client = app.test_client()
    edit_suggestions.prepare_photo(db, pid, _media_dir(app))
    entry = _status(client, pid)["photos"][str(pid)]

    accepted = client.post(f"/api/edit-suggestions/{pid}/accept", json={"revision": entry["revision"]})
    assert accepted.status_code == 200
    recipe = db.get_photo_edit_recipe(pid)
    assert recipe["crop"] == pytest.approx(entry["crop"]) and recipe["adjustments"]
    assert _status(client, pid) == {"photos": {str(pid): {"status": "accepted"}}, "missing": [], "job": None}
    again = client.post(f"/api/edit-suggestions/{pid}/accept", json={"revision": entry["revision"]})
    assert again.status_code == 409 and again.get_json()["code"] == "edit_suggestion_changed"

    assert client.post("/api/undo").status_code == 200
    assert db.get_photo_edit_recipe(pid) is None
    # Undo removes the edit; the suggestion does not come back.
    assert _status(client, pid)["photos"][str(pid)] == {"status": "accepted"}
    assert edit_suggestions.prepare_photo(db, pid, _media_dir(app)) == "skipped"


def test_accept_without_the_crop_saves_only_the_adjustments(pick):
    app, db, pid = pick
    client = app.test_client()
    edit_suggestions.prepare_photo(db, pid, _media_dir(app))
    revision = db.edit_suggestions.get(pid)["revision"]
    response = client.post(
        f"/api/edit-suggestions/{pid}/accept", json={"revision": revision, "include_crop": False},
    )
    assert response.status_code == 200
    assert "crop" not in db.get_photo_edit_recipe(pid)


def test_discard_and_its_undo(pick):
    app, db, pid = pick
    client = app.test_client()
    edit_suggestions.prepare_photo(db, pid, _media_dir(app))
    revision = db.edit_suggestions.get(pid)["revision"]

    discarded = client.post(f"/api/edit-suggestions/{pid}/discard", json={"revision": revision}).get_json()
    assert _status(client, pid)["photos"][str(pid)] == {"status": "dismissed"}
    assert db.get_photo_edit_recipe(pid) is None
    assert edit_suggestions.prepare_photo(db, pid, _media_dir(app)) == "skipped"

    stale = client.post(f"/api/edit-suggestions/{pid}/restore",
                        json={"revision": revision, "decided_at": "earlier"})
    assert stale.status_code == 409
    restored = client.post(f"/api/edit-suggestions/{pid}/restore", json=discarded)
    assert restored.get_json() == {"ok": True, "restored": True}
    assert _status(client, pid)["photos"][str(pid)]["revision"] == revision


def test_undo_of_a_discard_is_refused_after_a_photo_becomes_inaccessible(pick):
    app, db, pid = pick
    directory = _media_dir(app)
    edit_suggestions.prepare_photo(db, pid, directory)
    revision = db.edit_suggestions.get(pid)["revision"]
    discarded = edit_suggestions.discard(db, pid, revision)

    home = db.catalog_key
    db.commit()
    unlink_library_folders(db)
    with pytest.raises(edit_suggestions.SuggestionConflict):
        edit_suggestions.restore(db, pid, revision, discarded["decided_at"], directory)
    db.photo_visibility.grant(home, [pid])
    db.commit()
    assert db.edit_suggestions.get(pid)["status"] == "dismissed"
    assert edit_suggestions.restore(db, pid, revision, discarded["decided_at"], directory)["restored"]


def test_a_photo_with_any_stored_edit_gets_no_suggestion(pick):
    app, db, pid = pick
    client = app.test_client()
    edit_suggestions.prepare_photo(db, pid, _media_dir(app))
    revision = db.edit_suggestions.get(pid)["revision"]
    # A stored recipe Vireo cannot read still counts as the photo's edit.
    db.conn.execute("INSERT INTO photo_edit_recipes (photo_id, recipe_json) VALUES (?, 'not json')", (pid,))
    db.commit()
    assert db.get_photo_edit_recipe(pid) is None

    assert _status(client, pid) == {"photos": {}, "missing": [], "job": None}
    response = client.post(f"/api/edit-suggestions/{pid}/accept", json={"revision": revision})
    assert response.status_code == 409 and "has an edit" in response.get_json()["error"]
    assert db.conn.execute("SELECT recipe_json FROM photo_edit_recipes").fetchone()[0] == "not json"
    assert edit_suggestions.prepare_photo(db, pid, _media_dir(app)) == "skipped"


def test_changed_analysis_replaces_an_open_suggestion(pick):
    app, db, pid = pick
    client = app.test_client()
    directory = _media_dir(app)
    edit_suggestions.prepare_photo(db, pid, directory)
    first = db.edit_suggestions.get(pid)["revision"]

    second_bird = {**BIRD, "box": {"x": .1, "y": .1, "w": .05, "h": .05}, "confidence": .8}
    db.detections.save(pid, [BIRD, second_bird], detector_model="MDV6")
    db.commit()
    assert _status(client, pid) == {"photos": {}, "missing": [pid], "job": None}
    stale = client.post(f"/api/edit-suggestions/{pid}/accept", json={"revision": first})
    assert stale.status_code == 409

    assert edit_suggestions.prepare_photo(db, pid, directory) == "ready"
    assert db.edit_suggestions.get(pid)["revision"] != first
    assert not os.path.exists(edit_suggestions.image_path(directory, pid, first))


def test_a_classifier_score_updated_in_place_replaces_an_open_suggestion(pick):
    """The background score decides whether a region is trusted as the animal,
    and a classifier run rewrites it without changing any prediction id."""
    app, db, pid = pick
    client = app.test_client()
    edit_suggestions.prepare_photo(db, pid, _media_dir(app))
    first = db.edit_suggestions.get(pid)["revision"]
    assert str(pid) in _status(client, pid)["photos"]
    detection = db.conn.execute("SELECT id FROM detections WHERE photo_id = ?", (pid,)).fetchone()[0]

    db.model_runs.record_classifier_match_score(
        detection, "bioclip-2", "fp", 0.21, score_kind="cosine", background_score=0.2,
    )
    db.commit()
    assert _status(client, pid) == {"photos": {}, "missing": [pid], "job": None}
    db.model_runs.record_classifier_match_score(
        detection, "bioclip-2", "fp", 0.21, score_kind="cosine", background_score=0.05,
    )
    db.commit()
    assert client.post(f"/api/edit-suggestions/{pid}/accept", json={"revision": first}).status_code == 409


def test_changed_focus_evidence_replaces_an_open_suggestion(pick):
    """Focus evidence orders the regions and so picks the main subject; a
    subject refresh rewrites it without changing any detection."""
    app, db, pid = pick
    client = app.test_client()
    directory = _media_dir(app)
    second_bird = {**BIRD, "box": {"x": .1, "y": .1, "w": .05, "h": .05}, "confidence": .8}
    db.detections.save(pid, [BIRD, second_bird], detector_model="MDV6")
    db.commit()
    assert edit_suggestions.prepare_photo(db, pid, directory) == "ready"
    first = db.edit_suggestions.get(pid)["revision"]
    before = db.edit_suggestions.signatures([pid], db.catalog_key)[pid]

    smaller = db.conn.execute(
        "SELECT id FROM detections WHERE photo_id = ? ORDER BY box_w LIMIT 1", (pid,),
    ).fetchone()[0]
    db.conn.execute(
        "INSERT INTO subject_focus (detection_id, af, sharp, continuity) VALUES (?, 1, 1, 1)",
        (smaller,),
    )
    db.commit()
    assert db.edit_suggestions.signatures([pid], db.catalog_key)[pid] != before
    assert _status(client, pid) == {"photos": {}, "missing": [pid], "job": None}
    assert client.post(f"/api/edit-suggestions/{pid}/accept", json={"revision": first}).status_code == 409
    assert edit_suggestions.prepare_photo(db, pid, directory) == "ready"
    assert db.edit_suggestions.get(pid)["revision"] != first


def test_cleanup_waits_for_an_image_whose_row_is_being_stored(pick, monkeypatch):
    """Every workspace's job shares the image folder. A cleanup that ran
    between an image taking its served name and its row being stored would
    delete an image the suggestion then points at."""
    import threading

    from db import Database
    from testing.waits import synchronization_timeout

    app, db, pid = pick
    directory = _media_dir(app)
    real = edit_suggestions._publish
    finished = threading.Event()

    def cleanup():
        other = Database(db._db_path)
        try:
            edit_suggestions.remove_unused_images(other, directory)
        finally:
            other.close()
            finished.set()

    thread = threading.Thread(target=cleanup)

    def publish(*args):
        # The image has its served name and no row names it yet.
        assert [name for name in os.listdir(os.path.join(directory, edit_suggestions.IMAGE_DIR))
                if name.endswith(".jpg")]
        thread.start()
        assert not finished.wait(0.3)
        return real(*args)

    monkeypatch.setattr(edit_suggestions, "_publish", publish)
    assert edit_suggestions.prepare_photo(db, pid, directory) == "ready"
    thread.join(synchronization_timeout(30))
    assert finished.is_set()
    revision = db.edit_suggestions.get(pid)["revision"]
    assert os.listdir(os.path.join(directory, edit_suggestions.IMAGE_DIR)) == [
        os.path.basename(edit_suggestions.image_path(directory, pid, revision)),
    ]


def test_cleanup_removes_only_staging_files_a_dead_process_left(pick):
    app, db, pid = pick
    directory = _media_dir(app)
    folder = os.path.join(directory, edit_suggestions.IMAGE_DIR)
    os.makedirs(folder, exist_ok=True)
    fresh, old = os.path.join(folder, "1-a.jpg.x.tmp"), os.path.join(folder, "1-b.jpg.y.tmp")
    for path in (fresh, old):
        with open(path, "wb") as handle:
            handle.write(b"x")
    long_ago = os.path.getmtime(old) - 2 * 3600
    os.utime(old, (long_ago, long_ago))

    edit_suggestions.remove_unused_images(db, directory)
    assert os.path.exists(fresh) and not os.path.exists(old)


def test_an_unlocated_subject_keeps_the_frame_and_says_why(pick):
    app, db, pid = pick
    db.detections.save(pid, [], detector_model="MDV6")
    db.commit()
    assert edit_suggestions.prepare_photo(db, pid, _media_dir(app)) == "ready"
    entry = _status(app.test_client(), pid)["photos"][str(pid)]
    assert entry["crop"] is None and entry["notes"] == ["No subject located."]


def test_high_iso_adds_camera_noise_reduction(pick):
    app, db, pid = pick
    db.conn.execute("UPDATE photos SET iso = 8000 WHERE id = ?", (pid,))
    db.commit()
    edit_suggestions.prepare_photo(db, pid, _media_dir(app))
    adjustments = json.loads(db.edit_suggestions.get(pid)["adjustments"])["adjustments"]
    assert adjustments["noise_reduction"] == 40 and adjustments["denoise_mode"] == "camera"


def test_prepare_job_reports_each_outcome_and_fails_on_an_unreadable_photo(pick):
    app, db, pid = pick
    client = app.test_client()
    started = client.post("/api/edit-suggestions/prepare", json={"photo_ids": [pid]}).get_json()
    job = wait_for_job_via_client(client, started["job_id"])
    assert job["status"] == "completed"
    assert job["result"]["ready"] == 1 and job["result"]["failed"] == 0
    assert _status(client, pid)["photos"][str(pid)]["status"] == "open"

    # Make the photo need a new suggestion, then take its file away.
    db.detections.save(pid, [], detector_model="MDV6")
    db.commit()
    photo = db.photos.get(pid)
    os.remove(os.path.join(db.folders.get(photo["folder_id"])["path"], photo["filename"]))
    started = client.post("/api/edit-suggestions/prepare", json={"photo_ids": [pid]}).get_json()
    job = wait_for_job_via_client(client, started["job_id"])
    assert job["status"] == "failed"
    assert job["result"]["failed"] == 1 and job["result"]["errors"][0]["photo_id"] == pid
    assert client.post("/api/edit-suggestions/prepare", json={"photo_ids": []}).status_code == 400


# --- Process targets, the queued job and the pick hook ---------------------


def _set_per_species(db, count):
    import config as cfg

    cfg.save({**cfg.load(), "edit_suggestions_per_species": count})


@pytest.fixture
def owls(pick):
    """Five photos of one species, best score first; the last is the fixture's pick."""
    from labels_fingerprint import TOL_SENTINEL
    from services import photo_ingest

    app, db, pid = pick
    photo = db.photos.get(pid)
    folder = db.folders.get(photo["folder_id"])
    source = os.path.join(folder["path"], photo["filename"])
    ids = []
    for index in range(4):
        name = f"owl{index}.jpg"
        with open(source, "rb") as original, open(os.path.join(folder["path"], name), "wb") as copy:
            copy.write(original.read())
        ids.append(photo_ingest.add_photo(
            db, folder_id=folder["id"], filename=name, extension=".jpg",
            file_size=os.path.getsize(source), file_mtime=os.path.getmtime(source),
            width=6000, height=4500, timestamp=f"2024-07-01T09:0{index}:00",
        ))
    ids.append(pid)
    for index, photo_id in enumerate(ids):
        db.conn.execute("UPDATE photos SET quality_score = ? WHERE id = ?", (0.9 - index * 0.1, photo_id))
        detection = db.detections.save(photo_id, [BIRD], detector_model="MDV6")[0]
        db.predictions.add(
            detection_id=detection, species="Barred Owl", confidence=0.93,
            model="BioCLIP-2", labels_fingerprint=TOL_SENTINEL,
        )
    db.commit()
    return app, db, ids


def test_process_targets_are_the_top_photos_of_each_species_and_the_picks(owls):
    app, db, ids = owls
    media = _media_dir(app)
    targets = edit_suggestions.process_targets(db, None, media)
    # The pick leads its row; two more photos fill the top three.
    assert targets[0] == ids[4] and set(targets) == {ids[4], ids[0], ids[1]}

    assert edit_suggestions.process_targets(db, None, media, exclude=[ids[0]]) == [ids[4], ids[1]]
    edit_suggestions.prepare_photo(db, ids[1], media)
    assert set(edit_suggestions.process_targets(db, None, media)) == {ids[4], ids[0]}
    # The plan counts without the image files.
    assert set(edit_suggestions.process_targets(db, None, None)) == {ids[4], ids[0]}

    _set_per_species(db, 1)
    assert edit_suggestions.process_targets(db, None, media) == [ids[4]]
    _set_per_species(db, 0)
    assert edit_suggestions.process_targets(db, None, media) == []
    # With suggested edits off nothing is owed, and what exists stays.
    client = app.test_client()
    status = client.post(
        "/api/edit-suggestions/status", json={"photo_ids": ids, "top_ids": ids},
    ).get_json()
    assert status["missing"] == [] and status["top_per_species"] == 0
    assert status["photos"][str(ids[1])]["status"] == "open"


def test_a_pick_starts_a_suggested_edit_and_a_job_with_nothing_to_do_is_a_noop(owls):
    app, db, ids = owls
    client = app.test_client()

    assert client.post(f"/api/photos/{ids[0]}/flag", json={"flag": "flagged"}).status_code == 200
    jobs = [job for job in app._job_runner.list_jobs() if job["type"] == edit_suggestions.JOB_TYPE]
    assert len(jobs) == 1 and jobs[0]["origin"] == "system"
    job = wait_for_job_via_client(client, jobs[0]["id"])
    assert job["status"] == "completed" and job["result"]["ready"] == 1
    assert db.edit_suggestions.get(ids[0])["status"] == "open"
    assert db.get_photo_edit_recipe(ids[0]) is None

    # The same photo again: nothing to prepare, so the run says it did nothing.
    started = client.post("/api/edit-suggestions/prepare", json={"photo_ids": [ids[0]]}).get_json()
    job = wait_for_job_via_client(client, started["job_id"])
    assert job["result"]["skipped"] == 1 and job["result"]["noop"] is True

    # A reject starts nothing, and neither does a pick with the setting off.
    before = len(app._job_runner.list_jobs())
    client.post(f"/api/photos/{ids[1]}/flag", json={"flag": "rejected"})
    _set_per_species(db, 0)
    client.post(f"/api/photos/{ids[2]}/flag", json={"flag": "flagged"})
    assert len(app._job_runner.list_jobs()) == before


def test_photos_queued_while_the_job_runs_are_prepared_by_it(owls, monkeypatch):
    import threading

    app, db, ids = owls
    client = app.test_client()
    entered, release = threading.Event(), threading.Event()
    real = edit_suggestions.prepare_photo

    def held(*args, **kwargs):
        entered.set()
        assert release.wait(30)
        return real(*args, **kwargs)

    monkeypatch.setattr(edit_suggestions, "prepare_photo", held)
    first = client.post("/api/edit-suggestions/prepare", json={"photo_ids": [ids[0]]}).get_json()
    assert entered.wait(30)
    second = client.post("/api/edit-suggestions/prepare", json={"photo_ids": [ids[1]]}).get_json()
    assert second == {"job_id": first["job_id"], "joined": True, "total": 1}
    release.set()
    job = wait_for_job_via_client(client, first["job_id"])
    assert job["result"]["ready"] == 2 and job["result"]["total"] == 2
    assert db.edit_suggestions.get(ids[1])["status"] == "open"


def test_pause_during_cleanup_keeps_suggestion_queue_open(owls, monkeypatch):
    app, db, ids = owls
    client = app.test_client()
    runner = app._job_runner
    original = edit_suggestions.remove_unused_images

    def pause_once(*args, **kwargs):
        monkeypatch.setattr(edit_suggestions, "remove_unused_images", original)
        job = next(j for j in runner.list_jobs() if j["type"] == "edit-suggestions")
        assert runner.pause_job(job["id"])
        return original(*args, **kwargs)

    monkeypatch.setattr(edit_suggestions, "remove_unused_images", pause_once)
    url = "/api/edit-suggestions/prepare"
    job_id = client.post(url, json={"photo_ids": [ids[0]]}).json["job_id"]
    try:
        wait_for_job_via_client(client, job_id, terminal=("paused",), timeout=5)
        assert _status(client, ids[0])["job"]["status"] == "paused"
        assert client.post(url, json={"photo_ids": [ids[1]]}).json["job_id"] == job_id
        assert db.edit_suggestions.get(ids[1]) is None
        assert runner.resume_job(job_id)
        assert wait_for_job_via_client(client, job_id)["result"]["ready"] == 2
    finally:
        runner.cancel_job(job_id)


def test_photos_queued_while_the_job_cleans_up_are_prepared_by_it(owls, monkeypatch):
    import threading

    app, db, ids = owls
    client = app.test_client()
    entered, release = threading.Event(), threading.Event()
    real = edit_suggestions.remove_unused_images

    def held(*args, **kwargs):
        entered.set()
        assert release.wait(30)
        return real(*args, **kwargs)

    monkeypatch.setattr(edit_suggestions, "remove_unused_images", held)
    first = client.post("/api/edit-suggestions/prepare", json={"photo_ids": [ids[0]]}).get_json()
    assert entered.wait(30)
    second = client.post("/api/edit-suggestions/prepare", json={"photo_ids": [ids[1]]}).get_json()
    assert second["job_id"] == first["job_id"] and second["joined"] is True
    release.set()
    job = wait_for_job_via_client(client, first["job_id"])
    assert job["result"]["ready"] == 2 and job["result"]["total"] == 2
    assert db.edit_suggestions.get(ids[1])["status"] == "open"


def test_photos_queued_after_the_job_took_its_last_batch_get_a_new_job(owls, monkeypatch):
    import threading

    app, db, ids = owls
    closed, release = threading.Event(), threading.Event()
    real = edit_suggestions.SuggestionJobs._take_last

    def held(self, *args, **kwargs):
        batch = real(self, *args, **kwargs)
        if not batch and not release.is_set():
            closed.set()
            assert release.wait(30)
        return batch

    monkeypatch.setattr(edit_suggestions.SuggestionJobs, "_take_last", held)
    client = app.test_client()
    first = client.post("/api/edit-suggestions/prepare", json={"photo_ids": [ids[0]]}).get_json()
    assert closed.wait(30)

    started = {}

    def enqueue():
        started.update(app.test_client().post(
            "/api/edit-suggestions/prepare", json={"photo_ids": [ids[1]]},
        ).get_json())

    late = threading.Thread(target=enqueue)
    late.start()
    release.set()
    late.join(30)
    assert started["job_id"] != first["job_id"] and started["joined"] is False
    job = wait_for_job_via_client(client, started["job_id"])
    assert job["result"]["ready"] == 1
    assert db.edit_suggestions.get(ids[1])["status"] == "open"


def test_cancel_drops_the_photos_queued_behind_the_running_batch(owls, monkeypatch):
    import threading

    app, db, ids = owls
    client = app.test_client()
    entered, release = threading.Event(), threading.Event()
    real = edit_suggestions.prepare_photo

    def held(*args, **kwargs):
        entered.set()
        assert release.wait(30)
        return real(*args, **kwargs)

    monkeypatch.setattr(edit_suggestions, "prepare_photo", held)
    first = client.post("/api/edit-suggestions/prepare", json={"photo_ids": [ids[0]]}).get_json()
    assert entered.wait(30)
    client.post("/api/edit-suggestions/prepare", json={"photo_ids": [ids[1]]})
    assert client.post(f"/api/jobs/{first['job_id']}/cancel").status_code == 200
    release.set()
    wait_for_job_via_client(client, first["job_id"])

    # A later run prepares only what it was asked for, not the cancelled queue.
    later = client.post("/api/edit-suggestions/prepare", json={"photo_ids": [ids[4]]}).get_json()
    job = wait_for_job_via_client(client, later["job_id"])
    assert job["result"]["total"] == 1
    assert db.edit_suggestions.get(ids[1]) is None


# --- the Process stage and its plan entry ----------------------------------


def _stage_run(app, db, *, abort=False, collection_id=1, exclude=None):
    """A PipelineRun for the suggest-edits stage, with a recording runner."""
    import threading
    from unittest.mock import MagicMock

    from db import Database
    from pipeline_stages.context import PipelineControl, PipelineParams, PipelineRun

    event = threading.Event()
    if abort:
        event.set()
    control = PipelineControl(
        should_abort=lambda flag: flag.is_set(), should_abort_without_pause=lambda flag: flag.is_set(),
        pause_checkpoint=lambda: False, cancellation_requested=lambda: False,
        pause_or_cancel_pending=lambda: False,
    )
    return PipelineRun(
        job={"id": "job-1"}, runner=MagicMock(), db_path=db._db_path, workspace_id=db.catalog_key,
        params=PipelineParams(exclude_photo_ids=exclude), abort=event,
        stages={"suggest_edits": {"status": "pending", "count": 0}}, result={"stages": {}}, errors=[],
        collection_id=collection_id, database_factory=Database,
        emit_progress=MagicMock(), update_stages=MagicMock(), control=control,
    )


def _all_photos_collection(db):
    return db.collections.add("Everything", "[]")


def test_process_stage_prepares_the_targets_and_reports_them(owls):
    from pipeline_stages.suggest_edits import suggest_edits_stage

    app, db, ids = owls
    media = _media_dir(app)
    run = _stage_run(app, db, collection_id=_all_photos_collection(db))
    db.commit()

    suggest_edits_stage(run, media_dir=media, source_offline_reason=lambda *_: None)

    assert run.stages["suggest_edits"]["status"] == "completed" and not run.errors
    assert run.result["stages"]["suggest_edits"] == {
        "ready": 3, "none": 0, "skipped": 0, "failed": 0, "total": 3, "not_reached": 0,
    }
    final = run.runner.update_step.call_args.kwargs
    assert final["status"] == "completed" and final["summary"] == "3 suggested"
    assert {pid for pid in ids if db.edit_suggestions.get(pid)} == {ids[4], ids[0], ids[1]}
    # Nothing became a photo's edit.
    assert all(db.get_photo_edit_recipe(pid) is None for pid in ids)

    # A second run has nothing left to do and says so.
    again = _stage_run(app, db, collection_id=run.collection_id)
    suggest_edits_stage(again, media_dir=media, source_offline_reason=lambda *_: None)
    assert again.runner.update_step.call_args.kwargs["summary"].startswith("Nothing to suggest")


def test_process_stage_is_skipped_when_aborted_or_off_and_stops_when_the_volume_is_gone(owls):
    from pipeline_stages.suggest_edits import suggest_edits_stage

    app, db, ids = owls
    media = _media_dir(app)
    collection = _all_photos_collection(db)
    db.commit()

    aborted = _stage_run(app, db, abort=True, collection_id=collection)
    suggest_edits_stage(aborted, media_dir=media, source_offline_reason=lambda *_: None)
    assert aborted.stages["suggest_edits"]["status"] == "skipped"
    assert db.edit_suggestions.get(ids[4]) is None

    # One unreadable photo fails alone; the run goes on and reports it.
    photo = db.photos.get(ids[0])
    folder = db.folders.get(photo["folder_id"])["path"]
    os.rename(os.path.join(folder, photo["filename"]), os.path.join(folder, "moved.jpg"))
    failed = _stage_run(app, db, collection_id=collection)
    suggest_edits_stage(failed, media_dir=media, source_offline_reason=lambda *_: None)
    assert failed.result["stages"]["suggest_edits"]["failed"] == 1
    assert failed.result["stages"]["suggest_edits"]["ready"] == 2
    assert any(f"Photo {ids[0]}" in error for error in failed.errors) and not failed.notes

    # The same failure with the volume gone stops the stage: a note, not an error.
    for pid in ids:
        db.edit_suggestions.remove_pending(pid)
    db.commit()
    offline = _stage_run(app, db, collection_id=collection)
    suggest_edits_stage(
        offline, media_dir=media, source_offline_reason=lambda *_: ("mount", "the share is not mounted"),
    )
    result = offline.result["stages"]["suggest_edits"]
    assert result["failed"] == 0 and result["not_reached"] >= 1
    assert len(offline.notes) == 1 and "the share is not mounted" in offline.notes[0]

    # A run whose collection was deleted has nothing to rank; it does not fail.
    gone = _stage_run(app, db, collection_id=collection + 999)
    suggest_edits_stage(gone, media_dir=media, source_offline_reason=lambda *_: None)
    assert gone.stages["suggest_edits"]["status"] == "skipped" and not gone.errors

    _set_per_species(db, 0)
    off = _stage_run(app, db, collection_id=collection)
    suggest_edits_stage(off, media_dir=media, source_offline_reason=lambda *_: None)
    assert off.stages["suggest_edits"]["status"] == "skipped"
    assert "off in Settings" in off.runner.update_step.call_args.kwargs["summary"]


def test_process_plan_counts_only_when_the_run_leaves_the_ranking_alone(owls):
    from pipeline_plan import PipelinePlanParams, _suggest_edits_plan

    app, db, ids = owls
    collection = _all_photos_collection(db)
    db.commit()
    params = PipelinePlanParams(collection_id=collection)

    changing = _suggest_edits_plan(db, params, False, ranking_will_change=True)
    assert changing["state"] == "will-run" and "top 3 photos of each species" in changing["summary"]
    assert "pending" not in changing["detail"]

    counted = _suggest_edits_plan(db, params, False, ranking_will_change=False)
    assert counted == {
        "state": "will-run", "summary": "Will suggest edits for 3 photos",
        "detail": {"per_species": 3, "pending": 3},
    }
    for pid in (ids[4], ids[0], ids[1]):
        edit_suggestions.prepare_photo(db, pid, _media_dir(app))
    assert _suggest_edits_plan(db, params, False, ranking_will_change=False)["state"] == "done-prior"

    # A folder scope has no ranking to count before the run builds its collection.
    assert "pending" not in _suggest_edits_plan(
        db, PipelinePlanParams(photo_ids=ids), False, ranking_will_change=False,
    )["detail"]
    assert _suggest_edits_plan(db, params, True, ranking_will_change=False)["state"] == "will-skip"
    _set_per_species(db, 0)
    assert _suggest_edits_plan(db, params, False, ranking_will_change=True) == {
        "state": "will-skip", "summary": "Off: Suggested edits per species is 0 in Settings",
    }


def test_publication_reuses_open_tone_but_respects_dismissal_and_saved_edit(pick):
    from publication import Publication

    app, db, pid = pick
    directory = _media_dir(app)
    assert edit_suggestions.prepare_photo(db, pid, directory) == "ready"
    row = db.edit_suggestions.get(pid)
    photo = db.photos.get(pid)
    folder = db.folders.get(photo["folder_id"])
    plan = edit_suggestions.publication_plan(db, photo, folder, directory)
    assert plan.subject is not None
    recipe = plan.balanced
    assert recipe["adjustments"]["exposure"] == json.loads(row["adjustments"])["adjustments"]["exposure"]
    assert recipe["crop"]["w"] > json.loads(row["crop"])["w"]
    assert db.edit_suggestions.get(pid) == row
    edit_suggestions.discard(db, pid, row["revision"])
    assert edit_suggestions.publication_plan(db, photo, folder, directory) is None
    db.set_photo_edit_recipe(pid, {"rotation": 90})
    version = Publication(db, directory, db.effective_config()).explicit(pid)
    assert version.recipe["rotation"] == 90 and not version.automatic


def test_interactive_scene_rule_preserves_publication_inputs_but_keeps_still_matter(pick, monkeypatch):
    import hashlib

    from config import config_value
    from publication import _revision
    from site_selections import catalog_inputs

    app, db, pid = pick
    directory = _media_dir(app)
    # Recreate a suggestion from before the scene rule, including its exact
    # region layout. The keep flag was added between the verdict and box.
    signature = json.loads(db.edit_suggestions.signatures([pid], db.catalog_key)[pid])
    (region,) = json.loads(signature[2])
    assert region.pop(5) == 0
    signature[2] = json.dumps([region], separators=(",", ":"))
    floor = config_value(db.effective_config(), "detector_confidence")
    old = hashlib.sha1(f"1|{floor}|{json.dumps(signature)}".encode(), usedforsecurity=False).hexdigest()
    assert edit_suggestions.fingerprints(db, [pid], publication=True)[pid] != old
    assert edit_suggestions.fingerprints(db, [pid])[pid] != old
    old = edit_suggestions.fingerprints(db, [pid], publication=True)[pid]

    with db.transaction():
        db.edit_suggestions.publish(pid, status="open", revision="first", fingerprint=old,
                                    adjustments=json.dumps({"adjustments": {"exposure": .25}}))
    photo = db.photos.get(pid)
    folder = db.folders.get(photo["folder_id"])
    plan = edit_suggestions.publication_plan(db, photo, folder, directory)
    assert plan.balanced["adjustments"]["exposure"] == .25
    with pytest.raises(edit_suggestions.SuggestionConflict):
        edit_suggestions.accept(db, pid, "first", include_crop=False)

    inputs, revision = catalog_inputs(db, [pid]), _revision(db, pid)
    with monkeypatch.context() as changed:
        changed.setattr(edit_suggestions.rules, "RULES_VERSION", edit_suggestions.rules.RULES_VERSION + 1)
        assert catalog_inputs(db, [pid]) != inputs and _revision(db, pid) != revision
    with db.transaction():
        db.conn.execute("UPDATE detections SET kept_subject=1 WHERE photo_id=?", (pid,))
    assert catalog_inputs(db, [pid]) != inputs and _revision(db, pid) != revision


def test_scene_box_stops_vetoing_the_crop_unless_explicitly_kept(pick):
    app, db, pid = pick
    scene = dict(BIRD, box=dict(x=0., y=0., w=1., h=1.))
    (region,) = db.detections.save(pid, [scene], detector_model="megadetector-v6")
    db.commit()
    directory = _media_dir(app)
    assert edit_suggestions.prepare_photo(db, pid, directory) == "ready"
    assert _status(app.test_client(), pid)["photos"][str(pid)]["crop"]
    db.conn.execute("UPDATE detections SET kept_subject=1 WHERE id=?", (region,))
    db.commit()
    assert _status(app.test_client(), pid)["missing"] == [pid]
    assert edit_suggestions.prepare_photo(db, pid, directory) == "ready"
    assert not _status(app.test_client(), pid)["photos"][str(pid)]["crop"]


def test_a_faint_region_away_from_the_focus_point_keeps_the_full_frame(pick):
    """The detector can miss the bird and box a blurred patch. Cropping to it
    would cut the bird out of a suggestion and out of a published photo."""
    from publication import Publication

    app, db, pid = pick
    directory = _media_dir(app)
    patch = dict(BIRD, box=dict(x=.45, y=.1, w=.1, h=.1), confidence=.37)
    (region,) = db.detections.save(pid, [patch], detector_model="MDV6")

    def focus_at(y):
        tags = {"AFImageWidth": 6000, "AFImageHeight": 4500, "AFAreaXPosition": 3000,
                "AFAreaYPosition": y * 4500, "AFAreaWidth": 200, "AFAreaHeight": 200}
        db.conn.execute("UPDATE photos SET exif_data=? WHERE id=?", (json.dumps({"MakerNotes": tags}), pid))
        db.commit()

    def published():
        photo = db.photos.get(pid)
        plan = edit_suggestions.publication_plan(db, photo, db.folders.get(photo["folder_id"]), directory)
        run = Publication(db, directory, db.effective_config())
        for _ in range(2):  # the life list and Highlights both choose the photo
            run.note_off_focus({"id": pid, "filename": photo["filename"]})
        return plan.balanced.get("crop"), run.review

    focus_at(.15)
    crop, review = published()
    assert crop and not review
    assert edit_suggestions.prepare_photo(db, pid, directory) == "ready"
    client = app.test_client()
    earlier = _status(client, pid)["photos"][str(pid)]["revision"]
    # A later metadata read can move the focus point, which puts the suggestion out of date.
    focus_at(.7)
    assert _status(client, pid)["missing"] == [pid]
    stale = client.post(f"/api/edit-suggestions/{pid}/accept", json={"revision": earlier})
    assert stale.status_code == 409
    crop, review = published()
    assert not crop
    assert len(review) == 1 and "focus point" in review[0]
    assert edit_suggestions.prepare_photo(db, pid, directory) == "ready"
    entry = _status(client, pid)["photos"][str(pid)]
    assert not entry["crop"] and any("focus point" in note for note in entry["notes"])

    # The reviewer's own choice of subject settles it.
    with db.transaction():
        db.conn.execute("INSERT INTO photo_subject_choices (photo_id, detection_id) VALUES (?, ?)", (pid, region))
    crop, review = published()
    assert crop and not review
