"""Suggested edits: preparing, reading, accepting and discarding them."""

import io
import json
import os

import numpy as np
import pytest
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
    return response.get_json()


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


def test_undo_of_a_discard_is_refused_from_a_workspace_that_cannot_see_the_photo(pick):
    app, db, pid = pick
    directory = _media_dir(app)
    edit_suggestions.prepare_photo(db, pid, directory)
    revision = db.edit_suggestions.get(pid)["revision"]
    discarded = edit_suggestions.discard(db, pid, revision)

    home = db.active_workspace_id
    elsewhere = db.create_workspace("Elsewhere")
    db.commit()
    db.set_active_workspace(elsewhere)
    with pytest.raises(edit_suggestions.SuggestionConflict):
        edit_suggestions.restore(db, pid, revision, discarded["decided_at"], directory)
    db.set_active_workspace(home)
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
    before = db.edit_suggestions.signatures([pid], db.require_workspace_id())[pid]

    smaller = db.conn.execute(
        "SELECT id FROM detections WHERE photo_id = ? ORDER BY box_w LIMIT 1", (pid,),
    ).fetchone()[0]
    db.conn.execute(
        "INSERT INTO subject_focus (detection_id, af, sharp, continuity) VALUES (?, 1, 1, 1)",
        (smaller,),
    )
    db.commit()
    assert db.edit_suggestions.signatures([pid], db.require_workspace_id())[pid] != before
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
