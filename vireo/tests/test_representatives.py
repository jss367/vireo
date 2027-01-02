"""A later import can improve a representative without changing it behind the user's back."""

import base64
import hashlib
import io
import json
import threading
from contextlib import closing
from pathlib import Path

import pytest
import representative_jobs
import representative_quality as quality
import representative_review as review
import representative_updates as updates
from db import Database
from PIL import Image, ImageFilter
from publication import Publication
from services import keyword_tagging
from services.species_choices import choose_best
from testing.waits import synchronization_timeout
from wait import wait_for_job_via_client

NAME = "Northern Shoveler"
URL = "/api/representatives"
BOX = dict(x=0.25, y=0.25, w=0.5, h=0.5)


def _features(value):
    return dict.fromkeys(quality.WEIGHTS, value)


@pytest.fixture
def flock(app_and_db, tmp_path, monkeypatch):
    app, db = app_and_db
    folder = db.conn.execute(
        "INSERT INTO folders (path,name,status) VALUES (?, 'birds', 'ok')", (str(tmp_path),)
    ).lastrowid
    db.conn.execute("INSERT INTO workspace_folders (workspace_id, folder_id) VALUES (?, ?)", (db.catalog_key, folder))
    keyword = db.keywords.add(NAME, is_species=True)

    def photo(num, date):
        filename = f"frame-{num}.jpg"
        exif = Image.Exif()
        exif[270] = "Private"
        Image.effect_noise((360, 240), 15).convert("RGB").save(tmp_path / filename, exif=exif)
        pid = db.conn.execute(
            "INSERT INTO photos (folder_id, filename, timestamp, width, height) VALUES (?, ?, ?, 360, 240)",
            (folder, filename, date),
        ).lastrowid
        keyword_tagging.tag_photo(db, pid, keyword)
        return pid

    with db.transaction():
        old = photo(2175, "2026-03-09T12:00:00")
        for i in range(9):
            challenger = photo(2565 + i, f"2025-12-13T12:00:00.{i}")
        choose_best(db, NAME, old)

    def inspect(run, candidate, taxon_class):
        value = 0.9 if candidate.pid == challenger else 0.5
        return dict(
            id=candidate.pid,
            pixels=100000,
            features=_features(value),
            usable=True,
            measured=True,
            recipe=None,
            automatic=False,
            eye=None,
            center=[0.5, 0.5],
            date=candidate.photo["timestamp"],
            filename=candidate.photo["filename"],
        )

    monkeypatch.setattr(Publication, "_sample", lambda self, row, boxes: (0.5, BOX, True))
    monkeypatch.setattr(review, "inspect_frame", inspect)
    return app.test_client(), db, app.config["THUMB_CACHE_DIR"], old, challenger


def _check(client):
    result = client.post(URL + "/review", json={"species": NAME})
    job = wait_for_job_via_client(client, result.json["job_id"])
    assert job["status"] == "completed", job
    result = client.get(URL).json
    assert len(result["pending"]) == 1, result
    return result["pending"][0]


def _scan(db, cache, **opts):
    return review.review(db, cache, lambda: None, lambda *args: None, **opts)


def test_restart_prioritizes_unfinished_species_and_reuses_saved_result(flock, monkeypatch):
    _, db, cache, _, _ = flock
    original = review.entries(db)
    ((key, entry),) = original.items()
    second = dict(entry, species="Another bird", photos=entry["photos"][:1])
    monkeypatch.setattr(review, "entries", lambda *args: {key: entry, "second": second})

    def stop_after_first(done, total, name, reused):
        if done == 1:
            raise InterruptedError()

    with pytest.raises(InterruptedError):
        review.review(db, cache, lambda: None, stop_after_first)
    (saved,) = review.records(db, "pending")
    assert review.read(db, "completed." + key)["revision"] == 1
    assert review.read(db, "completed.second") is None
    assert not review.read(db, "last")

    def fail_if_compared(*args, **kwargs):
        pytest.fail("A matching comparison should not run again")

    monkeypatch.setattr(Publication, "_candidates", fail_if_compared)
    events = []
    with closing(Database(db._db_path, initialize_schema=False)) as reopened:
        result = review.review(reopened, cache, lambda: None, lambda *args: events.append(args))
    assert events == [(0, 2, second["species"], 0), (1, 2, NAME, 0), (2, 2, "", 1)]
    assert result == dict(species=2, suggested=1, compared=0, unavailable=0, reused=1)
    assert review.records(db, "pending") == [saved]
    assert review.read(db, "revision." + key) == 1
    assert _scan(db, cache)["reused"] == 2


def test_legacy_revisions_are_rechecked_after_untouched_species(flock, monkeypatch):
    _, db, cache, _, _ = flock
    ((key, entry),) = review.entries(db).items()
    with db.transaction():
        review.write(db, "revision." + key, 5)
    second = dict(entry, species="New bird", photos=entry["photos"][:1])
    monkeypatch.setattr(review, "entries", lambda *args: {key: entry, "second": second})
    names = []
    stats = review.review(db, cache, lambda: None, lambda done, total, name, reused: names.append(name))
    assert names == ["New bird", NAME, ""]
    assert stats["reused"] == 0 and stats["suggested"] == 1
    assert review.read(db, "completed." + key)["revision"] == 6


def test_resume_rechecks_changed_files_catalog_settings_and_preferences(flock, tmp_path, monkeypatch):
    import site_selections

    _, db, cache, old, _ = flock
    assert _scan(db, cache)["suggested"] == 1
    assert _scan(db, cache)["reused"] == 1
    # Even a frame outside the original shortlist can become a finalist.
    path = tmp_path / "frame-2568.jpg"
    path.write_bytes(path.read_bytes() + b"new")
    assert _scan(db, cache)["compared"] > 0
    with db.transaction():
        db.conn.execute("UPDATE photos SET rating = 4 WHERE id = ?", (old,))
    assert _scan(db, cache)["compared"] > 0
    monkeypatch.setattr(site_selections, "_SELECTION_VERSION", 999)
    assert _scan(db, cache)["compared"] > 0
    monkeypatch.setattr(review, "ranking_weights", lambda *args: dict(quality.WEIGHTS, detail=.2))
    assert _scan(db, cache)["compared"] > 0
    assert _scan(db, cache)["reused"] == 1


def test_resume_respects_decisions_and_reuses_no_suggestion(flock):
    _, db, cache, _, _ = flock
    _scan(db, cache)
    (pair,) = review.records(db, "pending")
    review.decide(db, cache, pair["key"], pair["token"], False)
    stats = _scan(db, cache)
    assert stats["compared"] > 0 and stats["suggested"] == 0
    assert _scan(db, cache)["reused"] == 1
    assert not review.records(db, "pending")


@pytest.mark.parametrize("scope", ["card", "single"])
def test_partial_reviews_do_not_supply_a_whole_library_result(flock, scope):
    _, db, cache, _, new = flock
    opts = dict(touched=[new]) if scope == "card" else dict(species=NAME)
    assert _scan(db, cache)["compared"] > 0
    assert _scan(db, cache, **opts)["compared"] > 0
    assert not review.records(db, "completed")
    assert _scan(db, cache)["compared"] > 0


def test_failed_measurement_is_retried(flock, monkeypatch):
    _, db, cache, _, _ = flock
    inspect = review.inspect_frame

    def unavailable(*args):
        raise OSError("temporary read failure")

    monkeypatch.setattr(review, "inspect_frame", unavailable)
    assert _scan(db, cache)["unavailable"]
    assert not review.records(db, "completed")
    monkeypatch.setattr(review, "inspect_frame", inspect)
    assert _scan(db, cache)["suggested"] == 1


def test_retry_remeasures_only_the_photo_that_used_a_fallback(flock, monkeypatch):
    _, db, cache, old, _ = flock
    inspect = review.inspect_frame
    inspected = []

    def prepare(run, candidate, taxon_class):
        inspected.append(candidate.pid)
        if candidate.pid == old and inspected.count(old) == 1:
            # A failed edit still provides a usable measurement of the original.
            run.review.append("automatic edit unavailable")
        return inspect(run, candidate, taxon_class)

    monkeypatch.setattr(review, "inspect_frame", prepare)
    assert _scan(db, cache)["suggested"] == 1
    assert not review.records(db, "completed")
    first_pass = len(inspected)
    assert _scan(db, cache)["suggested"] == 1
    assert inspected[first_pass:] == [old]
    assert _scan(db, cache)["reused"] == 1


def test_unreadable_incumbent_cannot_erase_a_saved_suggestion(flock, monkeypatch):
    _, db, cache, _, _ = flock
    _scan(db, cache)
    (pair,) = review.records(db, "pending")

    def unavailable(*args, **kwargs):
        return None

    monkeypatch.setattr(review, "candidate_inputs", unavailable)
    assert _scan(db, cache)["unavailable"] > 0
    assert not review.records(db, "completed")
    assert review.records(db, "pending") == [pair]
    assert review.read(db, "revision." + pair["key"]) == 1


def test_species_completion_rolls_back_with_the_result(flock, monkeypatch):
    _, db, cache, _, _ = flock
    write = review.write

    def fail_on_completion(db, key, value):
        if key.startswith("completed."):
            raise OSError("could not save")
        write(db, key, value)

    monkeypatch.setattr(review, "write", fail_on_completion)
    with pytest.raises(OSError, match="could not save"):
        _scan(db, cache)
    for name in ("pending", "leader", "revision", "completed"):
        assert not review.records(db, name)


def test_cancel_mid_species_keeps_measurements_without_marking_done(flock, monkeypatch):
    _, db, cache, _, _ = flock
    inspect = review.inspect_frame
    inspected = []

    def interrupted(run, candidate, taxon_class):
        inspected.append(candidate.pid)
        if len(inspected) == 2:
            raise InterruptedError()
        return inspect(run, candidate, taxon_class)

    monkeypatch.setattr(review, "inspect_frame", interrupted)
    with pytest.raises(InterruptedError):
        _scan(db, cache)
    assert not review.records(db, "completed")
    assert not review.records(db, "pending")
    assert _scan(db, cache)["suggested"] == 1
    assert inspected.count(inspected[0]) == 1 and inspected[1] == inspected[2]


def test_two_full_review_requests_share_one_job_while_a_single_species_queues(flock, monkeypatch):
    client, _, _, _, _ = flock
    entered, release = threading.Event(), threading.Event()
    load = review.entries

    def block(*args):
        entered.set()
        assert release.wait(synchronization_timeout(10))
        return load(*args)

    monkeypatch.setattr(review, "entries", block)
    full = client.post(URL + "/review", json={}).json["job_id"]
    try:
        assert entered.wait(synchronization_timeout(10))
        assert client.post(URL + "/review", json={}).json["job_id"] == full
        single = client.post(URL + "/review", json={"species": NAME}).json["job_id"]
        assert single != full
    finally:
        release.set()
    for job in (full, single):
        assert wait_for_job_via_client(client, job)["status"] == "completed"


@pytest.fixture
def busy_lane(flock):
    """Another comparison has the turn until the test releases it."""
    client, _, _, _, _ = flock
    runner = client.application._job_runner
    entered, release = threading.Event(), threading.Event()

    def hold(job):
        with runner.turn(job["id"], representative_jobs.LANE):
            entered.set()
            assert release.wait(synchronization_timeout(10))

    runner.start("representatives", hold, workspace_id=1)
    assert entered.wait(synchronization_timeout(10))
    yield runner, release
    release.set()


def _changed(runner, db, cache, photos):
    return representative_jobs.start(runner, db._db_path, db.catalog_key, cache, touched=photos)


def _record_reviews(monkeypatch):
    reviewed = []

    def record(db, cache, checkpoint, progress, touched=None, species=None, **kwargs):
        reviewed.append((touched, species))
        return {"species": 0}

    monkeypatch.setattr(representative_jobs, "review", record)
    return reviewed


def test_saves_made_while_a_comparison_waits_join_it(flock, busy_lane, monkeypatch):
    client, db, cache, old, new = flock
    runner, release = busy_lane
    reviewed = _record_reviews(monkeypatch)
    waiting = _changed(runner, db, cache, {old})
    assert _changed(runner, db, cache, {new}) == waiting
    assert _changed(runner, db, cache, {old, new}) == waiting
    assert runner.get(waiting)["config"]["photos"] == 2
    # A person who asked for one species gets that species, in its own job.
    single = client.post(URL + "/review", json={"species": NAME}).json["job_id"]
    assert single != waiting
    release.set()
    for job in (waiting, single):
        assert wait_for_job_via_client(client, job)["status"] == "completed"
    assert reviewed == [({old, new}, None), (None, NAME)]
    saved = db.conn.execute("SELECT config FROM job_history WHERE id=?", (waiting,)).fetchone()
    assert json.loads(saved["config"])["photos"] == 2


def test_a_save_does_not_join_a_paused_comparison(flock, busy_lane, monkeypatch):
    client, db, cache, old, new = flock
    runner, release = busy_lane
    reviewed = _record_reviews(monkeypatch)
    paused = _changed(runner, db, cache, {old})
    assert runner.pause_job(paused)
    later = _changed(runner, db, cache, {new})
    assert later != paused
    release.set()
    assert wait_for_job_via_client(client, later)["status"] == "completed"
    assert reviewed == [({new}, None)]
    assert runner.resume_job(paused)
    assert wait_for_job_via_client(client, paused)["status"] == "completed"
    assert reviewed[1:] == [({old}, None)]


def test_a_save_after_the_comparison_began_or_was_cancelled_gets_its_own_job(flock, busy_lane, monkeypatch):
    client, db, cache, old, new = flock
    runner, release = busy_lane
    began, finish = threading.Event(), threading.Event()
    reviewed = []

    def record(db, cache, checkpoint, progress, touched=None, species=None, **kwargs):
        reviewed.append(touched)
        began.set()
        assert finish.wait(synchronization_timeout(10))
        return {"species": 0}

    monkeypatch.setattr(representative_jobs, "review", record)
    cancelled = _changed(runner, db, cache, {old})
    assert runner.cancel_job(cancelled)
    first = _changed(runner, db, cache, {new})
    assert first != cancelled
    release.set()
    try:
        assert began.wait(synchronization_timeout(10))
        second = _changed(runner, db, cache, {old})
        assert second != first
    finally:
        finish.set()
    for job in (first, second):
        assert wait_for_job_via_client(client, job)["status"] == "completed"
    assert reviewed == [{new}, {old}]
    assert wait_for_job_via_client(client, cancelled)["status"] == "cancelled"
    assert not representative_jobs._waiting[runner]


def test_historical_burst_review_and_website_approval(flock):
    client, db, cache, old, new = flock
    pair = _check(client)
    assert pair["current"]["id"] == old and pair["proposed"]["id"] == new
    assert client.get(URL + "?count=1").json == {"count": 1, "species": NAME}
    assert client.get(URL).json["approved"] == []
    assert not updates.destination(cache).exists()
    assert next(iter(review.entries(db).values()))["photos"][0]["id"] == old
    ref = {k: pair[k] for k in ("key", "token")}
    preview = client.get(f"{URL}/{pair['key']}/{pair['token']}/proposed")
    assert preview.status_code == 200
    assert client.post(URL + "/stage", json={"items": [ref]}).status_code == 409
    response = client.post(URL + "/decide", json={**ref, "action": "use"})
    assert response.status_code == 200, response.json
    assert next(iter(review.entries(db).values()))["photos"][0]["id"] == new
    assert not updates.destination(cache).exists()
    assert client.post(URL + "/decide", json={**ref, "action": "keep"}).status_code == 409
    assert client.post(URL + "/stage", json={"items": [ref, ref]}).status_code == 400
    response = client.post(URL + "/stage", json={"items": [ref]})
    job = wait_for_job_via_client(client, response.json["job_id"])
    assert job["status"] == "completed", job
    status = client.get(URL).json
    assert status["pending"] == status["approved"] == []
    path = Path(status["staged"]["path"])
    assert hashlib.sha256(path.read_bytes()).hexdigest() == path.stem
    payload = json.loads(path.read_text())
    assert payload["format"] == "vireo-replacements-1"
    (item,) = payload["changes"]
    data = base64.b64decode(item.pop("jpeg"))
    assert item == dict(species=NAME, previous=old, photo=new)
    assert data == preview.data
    with Image.open(io.BytesIO(data)) as image:
        assert not image.getexif()


def test_keep_remembers_pair_and_only_revisits_affected_species(flock):
    client, db, cache, old, new = flock
    assert review.entries(db, species=NAME.lower())
    assert _scan(db, cache, touched=[])["species"] == 0
    assert _scan(db, cache, touched=[new])["suggested"] == 1
    (pair,) = review.records(db, "pending")
    review.decide(db, cache, pair["key"], pair["token"], False)
    assert _scan(db, cache)["suggested"] == 0
    assert len(review.read(db, "examples")) == 1
    assert not review.records(db, "approved")
    assert next(iter(review.entries(db).values()))["photos"][0]["id"] == old


def test_share_drop_during_comparison_retries_species_on_resume(flock, monkeypatch, photo_share):

    client, db, _, old, _ = flock
    inspected = []
    inspect = review.inspect_frame

    def disconnect(run, candidate, taxon_class):
        inspected.append(candidate.pid)
        if len(inspected) == 1:
            photo_share.online = False
            raise ValueError("source file missing")
        return inspect(run, candidate, taxon_class)

    monkeypatch.setattr(review, "inspect_frame", disconnect)
    job_id = client.post(URL + "/review", json={"species": NAME}).json["job_id"]
    paused = wait_for_job_via_client(client, job_id, terminal={"paused", "completed", "failed"})
    assert paused["status"] == "paused", paused
    assert "/share" in paused["progress"]["pause_reason"]
    assert inspected == [old]
    assert not review.records(db, "pending")
    assert not client.application._job_runner._turns._holders
    photo_share.online = True
    assert client.post(f"/api/jobs/{job_id}/resume").status_code == 200
    job = wait_for_job_via_client(client, job_id)
    assert job["status"] == "completed", job
    assert job["result"]["suggested"] == 1
    assert job["result"]["unavailable"] == 0
    assert inspected[:2] == [old, old]


def test_stepping_aside_restarts_the_species_from_fresh_rows(flock, monkeypatch):
    """A NAS transfer may move the photos while the comparison is parked."""
    from job_runner.turns import StepAside

    _, db, cache, old, new = flock
    parked, rows = [], []
    load = review.entries
    monkeypatch.setattr(review, "entries", lambda *args: rows.append(args) or load(*args))
    calls = iter([False, False, True])

    def checkpoint():
        if next(calls, False):
            raise StepAside()

    stats = review.review(
        db, cache, checkpoint, lambda *args: None, species=NAME, step_aside=lambda: parked.append(len(rows)),
    )
    assert parked == [1]
    assert len(rows) == 2
    assert stats["species"] == 1
    (pair,) = review.records(db, "pending")
    assert (pair["current"]["id"], pair["proposed"]["id"]) == (old, new)


def test_offline_review_keeps_pending_comparison_on_cancel(flock, monkeypatch, photo_share):
    import site_selections
    import volume_reachability

    client, db, _, _, _ = flock
    pending = _check(client)
    photo_share.online = False
    volume_reachability.photo_sources.mark_offline("/share")
    files = []
    monkeypatch.setattr(site_selections, "_files", lambda *args: files.append(args))
    job_id = client.post(URL + "/review", json={"species": NAME}).json["job_id"]
    paused = wait_for_job_via_client(client, job_id, terminal={"paused", "completed", "failed"})
    assert paused["status"] == "paused", paused
    assert client.post(f"/api/jobs/{job_id}/cancel").status_code == 200
    assert wait_for_job_via_client(client, job_id)["status"] == "cancelled"
    assert not files
    assert review.records(db, "pending")[0]["token"] == pending["token"]


def test_changed_original_blocks_acceptance(flock, tmp_path):
    client, db, cache, old, new = flock
    pair = _check(client)
    (tmp_path / pair["proposed"]["filename"]).unlink()
    assert client.post(URL + "/decide", json={**pair, "action": "use"}).status_code == 409
    assert not review.records(db, "approved")
    assert client.post(URL + "/decide", json={**pair, "action": "dismiss"}).status_code == 200
    assert not review.records(db, "pending")
    assert not review.read(db, "examples")


def test_reverted_choice_or_interrupted_batch_is_never_staged(flock):
    client, db, cache, old, new = flock
    pair = _check(client)
    items = [(pair["key"], pair["token"])]
    review.decide(db, cache, *items[0], True)

    def interrupt():
        raise InterruptedError()

    with pytest.raises(InterruptedError):
        updates.stage(db, cache, items, lambda: None, interrupt)
    with db.transaction():
        choose_best(db, NAME, old)
    with pytest.raises(ValueError, match="changed"):
        updates.stage(db, cache, items, lambda: None, lambda: None)
    assert not updates.destination(cache).exists()
    assert review.records(db, "approved")


def test_remembered_leader_that_no_longer_qualifies_is_replaced(flock, monkeypatch):
    client, db, cache, old, new = flock
    real = review.entries
    background = set()

    def algorithmic(*args, **kwargs):
        buckets = real(*args, **kwargs)
        for entry in buckets.values():
            entry["photos"] = [
                {**p, "is_highlighted": False, "scored_region_is_background": p["id"] in background}
                for p in entry["photos"]
            ]
        return buckets

    monkeypatch.setattr(review, "entries", algorithmic)
    (key,) = review.entries(db)
    assert _scan(db, cache)["compared"] > 0
    assert review.read(db, "leader." + key) == old
    # New subject measurements show the remembered leader is only background.
    background.add(old)
    stats = _scan(db, cache)
    assert stats["compared"] > 0
    leader = review.read(db, "leader." + key)
    assert leader != old
    assert leader in {p["id"] for p in review.entries(db)[key]["photos"] if review.eligible(p)}


def test_follow_only_when_enabled(flock, monkeypatch):
    client, db, cache, _, new = flock
    args = (None, db._db_path, db.catalog_key, cache, [new])
    monkeypatch.setattr(representative_jobs, "start", lambda *a, **kw: kw["touched"])
    assert representative_jobs.follow(*args) is None
    assert client.post(URL + "/automatic", json={"enabled": True}).status_code == 200
    assert representative_jobs.follow(*args) == {new}
    assert representative_jobs.follow(*args[:-1], []) is None


def test_missing_eye_and_marginal_gains_do_not_prompt():
    old = dict(features=_features(0.5), measured=False, eye=None)
    proposed = dict(
        features={**_features(0.53), "focus": 1.0, "face": 1.0},
        usable=True,
        stamp="candidate",
        measured=True,
        eye=[0.5, 0.5],
        pixels=100,
    )
    assert not review.decide_pair(old, [proposed], quality.WEIGHTS, [])
    old.update(measured=True, eye=[0.5, 0.5])
    assert review.decide_pair(old, [proposed], quality.WEIGHTS, [])
    assert not review.decide_pair(old, [proposed], quality.WEIGHTS, ["candidate"])


def test_measure_focus_and_preference_learning():
    image = Image.effect_noise((1200, 1200), 42)
    blurred = image.filter(ImageFilter.GaussianBlur(4))
    assert quality.eye_detail(image, [0.5, 0.5], BOX) > quality.eye_detail(blurred, [0.5, 0.5], BOX)
    weights = quality.personalized([{**_features(0.0), "background": 0.6}] * 250)
    assert quality.WEIGHTS["background"] < weights["background"] < 0.3
    assert sum(weights.values()) == pytest.approx(1.0)


def test_species_confirmation_follows_committed_edits_only(flock, monkeypatch):
    client, db, _, _, _ = flock
    calls = []
    monkeypatch.setattr(representative_jobs, "follow", lambda *args: calls.append(set(args[4])))
    client.post(URL + "/automatic", json={"enabled": True})
    assert client.post("/api/photos/1/keywords", json={"name": "Lake", "type": "location"}).status_code == 200
    assert not calls
    response = client.post("/api/encounters/species", json={"species": NAME, "photo_ids": [1, 2], "add": True})
    assert response.status_code == 200, response.json
    assert calls == [{1, 2}]
    db.review_tagged_ids = set()
    with pytest.raises(InterruptedError), db.transaction():
        keyword_tagging.tag_photo(db, 3, db.keywords.add("New species", is_species=True))
        raise InterruptedError()
    assert not db.review_tagged_ids


def test_alternatives_are_distinct_bursts_and_can_be_approved_individually(flock, monkeypatch):
    client, db, cache, old, new = flock
    # Create an independent earlier encounter, plus a similar frame in the winning burst.
    with db.transaction():
        db.conn.execute("UPDATE photos SET timestamp='2024-02-04T09:00:00' WHERE id=?", (new - 8,))
    inspect = review.inspect_frame

    def stronger(run, candidate, taxon_class):
        evidence = inspect(run, candidate, taxon_class)
        if candidate.pid in (new - 1, new - 8):
            evidence["features"] = _features(0.8)
        return evidence

    monkeypatch.setattr(review, "inspect_frame", stronger)
    _scan(db, cache)
    first, second = client.get(URL).json["pending"]
    assert client.get(URL + "?count=1").json == {"count": 1, "species": NAME}
    assert first["proposed"]["id"] == new and second["proposed"]["id"] == new - 8
    assert client.post(URL + "/decide", json={**second, "action": "use"}).status_code == 200
    assert client.post(URL + "/decide", json={**first, "action": "use"}).status_code == 409
    (approved,) = client.get(URL).json["approved"]
    assert approved["proposed"]["id"] == new - 8 and approved["current"]["id"] == old


def test_composition_uses_visible_bill_and_secondary_subjects():
    clear = dict(bill=[0.73, 0.5], eye=[0.6, 0.5], breast=[0.58, 0.56])
    turned = {**clear, "breast": [0.71, 0.55]}
    assert quality.profile(quality.Pose.CLEAR_HEAD, clear, BOX) > quality.profile(quality.Pose.CLEAR_HEAD, turned, BOX)
    assert quality.distractions(BOX, [BOX]) == 0.0
    assert quality.distractions(BOX, [BOX, dict(x=0.0, y=0.6, w=0.2, h=0.3)]) > 0.0


def test_shoveler_prefers_a_clear_eye_and_profile_over_sharp_feathers():
    """Rounded measurements from four original files, without private images."""

    def evidence(pid, detail, light, background, focus, face, pose):
        return dict(
            id=pid,
            stamp=str(pid),
            usable=True,
            measured=True,
            pixels=3000000,
            eye=[0.5, 0.5],
            features=dict(
                detail=detail,
                resolution=1.0,
                exposure=light,
                background=background,
                framing=1.0,
                focus=focus,
                face=face,
                pose=pose,
            ),
        )

    standing = evidence(1, 0.71, 0.38, 0.50, 0.21, 0.32, 0.54)
    swimming = evidence(2, 0.54, 0.92, 0.91, 1.0, 0.91, 0.99)
    turned = evidence(3, 0.72, 0.87, 0.86, 1.0, 1.0, 0.73)
    backlit = evidence(4, 0.71, 0.96, 0.87, 0.06, 0.52, 0.84)
    pair = review.decide_pair(standing, [turned, backlit, swimming], quality.WEIGHTS, [], {3: 1, 4: 1})
    assert pair["proposed"] == swimming
    assert [p["proposed"] for p in pair["alternatives"]] == [turned]
    assert quality.REASONS["focus"] in pair["reasons"]
    assert quality.REASONS["detail"] in pair["tradeoffs"]


def test_concurrent_dismissal_survives_a_background_pass(flock):
    client, db, cache, _, _ = flock
    row = _check(client)

    def dismiss_while_checking(done, total, name, reused):
        if name:
            review.dismiss(db, row["key"], row["token"])

    review.review(db, cache, lambda: None, dismiss_while_checking)
    assert not review.records(db, "pending")
    assert not review.read(db, "examples")


def test_offline_feedback_trains_and_applies_before_the_site_limit(flock):
    import representative_feedback as feedback
    from highlights_payload import HighlightsQuery, build_life_list_payload, selected_species_photos

    client, db, cache, old, new = flock
    path = feedback.location(db._db_path, db.catalog_key)
    with db.transaction():
        choose_best(db, NAME, old, source="codex")
        db.conn.execute("UPDATE folders SET status='missing'")
    rows = db.species_curation.get_life_list_candidates(photo_ids=[old, new], include_offline_folders=True)
    with feedback.edit(path) as data:
        for _ in range(2):
            feedback.record(data, rows, NAME, new, old, "The branch hides the body", "visibility")
        assert len(data["choices"]) == 1
        with pytest.raises(ValueError):
            feedback.record(data, rows, NAME, new, 9999999, "Not a member")
    policy = feedback.site_policy(db)
    assert policy["weights"]["visibility"] > quality.WEIGHTS["visibility"]
    assert client.get(URL).json["examples"] == 1
    with db.transaction():
        db.conn.execute("UPDATE folders SET status='ok'")
    assert build_life_list_payload(db, 1)["species"][0]["best"]["id"] == old
    life = build_life_list_payload(db, 1, feedback=policy)
    assert life["species"][0]["best"]["id"] == new
    assert "branch hides" not in json.dumps(life)
    rows, _ = selected_species_photos(db, HighlightsQuery(scope="workspace"), 1, feedback=policy)
    assert [p["id"] for p in rows[0]["photos"]] == [new]
    assert _scan(db, cache)["suggested"] == 0
    assert not review.records(db, "approved")
    with db.transaction():
        choose_best(db, NAME, old, source="User")
    assert build_life_list_payload(db, 1, feedback=policy)["species"][0]["best"]["id"] == old


def test_exclusions_are_reversible_and_website_only(flock):
    import representative_feedback as feedback
    from highlights_payload import build_highlights_payload, build_life_list_payload

    client, db, cache, old, new = flock
    route = URL + "/exclusion"
    assert client.post(route, json={"species": "Unknown", "exclude": True}).status_code == 409
    assert client.post(route, json={"species": NAME, "exclude": "yes"}).status_code == 400
    pair = _check(client)
    review.decide(db, cache, pair["key"], pair["token"], True)
    assert client.post(route, json={"species": NAME, "exclude": True}).status_code == 200
    assert client.get(URL).json["excluded"] == [NAME]
    policy = feedback.site_policy(db)
    assert build_life_list_payload(db, 1, feedback=policy)["species"] == []
    assert build_highlights_payload(db, feedback=policy)["buckets"] == []
    assert build_life_list_payload(db, 1)["species"][0]["best"]["id"] == new
    with pytest.raises(ValueError, match="excluded"):
        updates.stage(db, cache, [(pair["key"], pair["token"])], lambda: None, lambda: None)
    assert client.post(route, json={"species": NAME, "exclude": False}).status_code == 200
    assert client.get(URL).json["excluded"] == []
    assert build_life_list_payload(db, 1, feedback=feedback.site_policy(db))["species"][0]["best"]["id"] == new


def test_mask_gap_and_crop_reduce_body_visibility_without_assuming_missing_points_are_hidden():
    points = {"eye": (.2, .5), "breast": (.62, .4), "belly": (.8, .6)}
    mask = Image.new("L", (100, 100), 255)
    assert quality.body_visibility(points, None, mask) == 1
    assert quality.body_visibility({}, None, mask) is None
    assert quality.body_visibility(points, None, None) is None
    mask.paste(0, (31, 0, 61, 100))
    assert quality.body_visibility(points, None, mask) < .6
    assert quality.body_visibility(points, {"crop": dict(x=0, y=0, w=.45, h=1)}, None) < .6
    legacy = {k: 0.2 for k in quality.WEIGHTS if k not in {"prominence", "visibility"}}
    assert sum(quality.personalized([legacy]).values()) == pytest.approx(1)
    assert "visibility" not in quality.difference({"features": legacy}, {"features": _features(1)})


def test_filled_subject_area_does_not_credit_sky_between_wings():
    import numpy as np

    sky = np.zeros((100, 100), dtype=bool)
    sky[40:50, 30:70] = True
    assert quality.subject_area(BOX, sky, None) == pytest.approx(.04)
    assert quality.subject_area(BOX, sky, {"crop": BOX}) == pytest.approx(.01)
    assert quality.subject_area(BOX, None, None) == .25


def test_catalog_shortlist_does_not_auto_promote_unmeasured_silhouette():
    import representative_feedback as feedback

    first = dict(id=1, filename="flight.jpg", subject_size=.003, crop_complete=1., subject_y_median=60, subject_clip_low=.04, highlight_score=.69)
    other = dict(id=2, filename="sky.jpg", subject_size=.37, crop_complete=.86, subject_y_median=146, highlight_score=.45)
    assert quality.catalog_comparison([first, other], quality.WEIGHTS)
    entry = dict(species=NAME, photos=[first, other])
    assert feedback.apply(dict(choices=[], excluded=[], weights=quality.WEIGHTS), entry)
    assert entry["photos"][0]["id"] == 1


def test_agent_choice_is_scoped_and_supersedes_a_pending_comparison(flock):
    import representative_feedback as feedback

    client, db, cache, old, new = flock
    pair = _check(client)
    rows = db.species_curation.get_life_list_candidates(photo_ids=[old, new])
    path = feedback.location(db._db_path, db.catalog_key)
    with feedback.edit(path) as data:
        feedback.record(data, rows, NAME, new, old, "Clear head", "pose")
        with pytest.raises(ValueError, match="Another reviewer"), feedback.edit(path):
            pass
    assert client.post(URL + "/decide", json={**pair, "action": "use"}).status_code == 409
    entry = dict(species=NAME, photos=[dict(id=old, filename="a.jpg")])
    assert feedback.choice(data, entry) is None
    assert feedback.choice(data, dict(entry, photos=[dict(id=new, filename="reused-id.jpg")])) is None
    with feedback.edit(path) as data:
        feedback.record(data, rows, NAME, old, new, "More body", "visibility")
    assert len(data["choices"]) == 1 and data["choices"][0]["preferred"] == old


def test_feedback_pair_accepts_a_taxon_alias_but_not_another_taxon(flock):
    import representative_feedback as feedback

    client, db, cache, old, new = flock
    other = new - 1
    with db.transaction():
        (name_kw,) = db.conn.execute("SELECT id FROM keywords WHERE name = ?", (NAME,)).fetchone()
        alias = db.keywords.add("Spatula clypeata", is_species=True)
        different = db.keywords.add("Mallard", is_species=True)
        taxon, other_taxon = (
            db.conn.execute("INSERT INTO taxa (name, rank) VALUES (?, 'species')", (n,)).lastrowid
            for n in ("Spatula clypeata", "Anas platyrhynchos")
        )
        db.conn.executemany("UPDATE keywords SET taxon_id = ? WHERE id = ?",
                            [(taxon, name_kw), (taxon, alias), (other_taxon, different)])
        keyword_tagging.untag_photo(db, new, name_kw)
        keyword_tagging.tag_photo(db, new, alias)
        keyword_tagging.untag_photo(db, other, name_kw)
        keyword_tagging.tag_photo(db, other, different)
    data = {"version": 1, "choices": [], "excluded": []}
    item = feedback.record_pair(data, db.species_curation, NAME, new, old, "Clear head", "visibility")
    assert item["taxon_id"] == taxon and item["preferred"] == new
    item = feedback.record_pair(data, db.species_curation, "Spatula clypeata", old, new, "More body", "visibility")
    assert item["taxon_id"] == taxon and len(data["choices"]) == 1
    with pytest.raises(ValueError):
        feedback.record_pair(data, db.species_curation, NAME, other, old, "Wrong bird", "visibility")


def test_website_and_review_agree_on_personalized_full_resolution_evidence(flock, monkeypatch):
    from publication import Candidate

    _, db, cache, old, new = flock
    run = review.publication(db, cache)
    current, challenger = (Candidate({"id": pid}, .5, BOX) for pid in (old, new))
    # The body-visibility difference is a close call before explicit feedback.
    frames = {pid: dict(id=pid, features=_features(.5), usable=True, pixels=500, stamp=pid) for pid in (old, new)}
    frames[new]["features"]["visibility"] = 1.
    assert not quality.decide_pair(frames[old], [frames[new]], quality.WEIGHTS, ())
    run.representative_weights = quality.personalized([{"visibility": 1.}] * 10)
    decision = quality.decide_pair(frames[old], [frames[new]], run.representative_weights, ())
    assert decision["proposed"]["id"] == new
    monkeypatch.setattr(quality, "assess", lambda run, c, cls: frames[c.pid])
    ready = [current, challenger]
    run._representative(ready, [current.photo, challenger.photo], "Aves")
    assert ready[0].pid == new


def test_user_decisions_hold_in_the_website_preset_and_new_photos_can_still_compete(flock, monkeypatch):
    import representative_feedback as feedback
    from highlights_payload import HighlightsQuery, selected_species_photos

    _, db, cache, old, new = flock
    with db.transaction():
        choose_best(db, NAME, old, source="codex")
    pair = _scan(db, cache)
    assert pair["suggested"] == 1
    (item,) = review.records(db, "pending")
    review.decide(db, cache, item["key"], item["token"], False)
    assert _scan(db, cache)["suggested"] == 0
    policy = feedback.site_policy(db)
    assert policy["choices"][-1]["preferred"] == old
    inspect = review.inspect_frame

    def stronger(run, candidate, taxon_class):
        evidence = inspect(run, candidate, taxon_class)
        if candidate.pid == new - 1:
            evidence["features"] = _features(.96)
        return evidence

    monkeypatch.setattr(review, "inspect_frame", stronger)
    with db.transaction():
        db.conn.execute("UPDATE photos SET rating=4, timestamp='2024-01-01T01:01:01' WHERE id=?", (new - 1,))
    assert _scan(db, cache, touched=[new - 1])["suggested"] == 1
    (pending,) = review.records(db, "pending")
    assert pending["proposed"]["id"] == new - 1
    rows, _ = selected_species_photos(db, HighlightsQuery(scope="workspace"), 1, feedback=policy)
    assert rows[0]["photos"][0]["id"] == old


def test_published_guide_is_a_baseline_never_a_vote_or_permanent_lock(flock, tmp_path):
    import representative_feedback as feedback
    from highlights_payload import HighlightsQuery, selected_species_photos

    client, db, cache, old, new = flock
    published = old + 1
    with db.transaction():
        choose_best(db, NAME, old, source="codex")
    guide = tmp_path / "guide-data.js"
    row = dict(name=NAME, photos=[{"id": str(published)}])
    guide.write_text("const vireoGuide = " + json.dumps({"families": [], "others": [row]}) + ";\n")
    path = feedback.location(db._db_path, db.catalog_key)
    with feedback.edit(path) as data:
        assert feedback.sync_published(data, db.species_curation, guide) == {"published": 1}
    assert client.get(URL).json["examples"] == 0
    rows, _ = selected_species_photos(db, HighlightsQuery(scope="workspace"), 1, feedback=feedback.site_policy(db))
    assert rows[0]["photos"][0]["id"] == published
    guide.write_text(guide.read_text().replace(NAME, "Unrelated species"))
    with pytest.raises(ValueError, match="Check the catalog"), feedback.edit(path) as data:
        feedback.sync_published(data, db.species_curation, guide)
    pair = _check(client)
    assert pair["current"]["id"] == published and pair["proposed"]["id"] == new
    review.decide(db, cache, pair["key"], pair["token"], True)
    rows, _ = selected_species_photos(db, HighlightsQuery(scope="workspace"), 1, feedback=feedback.site_policy(db))
    assert rows[0]["photos"][0]["id"] == new
    assert review.records(db, "approved")[0]["current"]["id"] == published


def test_published_photo_with_both_taxon_aliases_counts_once_but_two_taxa_do_not(flock, tmp_path):
    import representative_feedback as feedback

    _, db, _, old, new = flock
    other = new - 1
    with db.transaction():
        (name_kw,) = db.conn.execute("SELECT id FROM keywords WHERE name = ?", (NAME,)).fetchone()
        alias = db.keywords.add("Spatula clypeata", is_species=True)
        different = db.keywords.add("Mallard", is_species=True)
        taxon, other_taxon = (
            db.conn.execute("INSERT INTO taxa (name, rank) VALUES (?, 'species')", (n,)).lastrowid
            for n in ("Spatula clypeata", "Anas platyrhynchos")
        )
        db.conn.executemany("UPDATE keywords SET taxon_id = ? WHERE id = ?",
                            [(taxon, name_kw), (taxon, alias), (other_taxon, different)])
        keyword_tagging.tag_photo(db, old, alias)
        keyword_tagging.tag_photo(db, other, different)
    guide = tmp_path / "guide-data.js"
    row = dict(name=NAME, scientific="Spatula clypeata", photos=[{"id": str(old)}])
    guide.write_text("const vireoGuide = " + json.dumps({"families": [], "others": [row]}) + ";\n")
    data = {"version": 1, "choices": [], "excluded": []}
    assert feedback.sync_published(data, db.species_curation, guide) == {"published": 1}
    (item,) = data["published"]
    assert item["taxon_id"] == taxon and item["preferred"] == old and item["species"] == NAME
    row = dict(name=NAME, scientific="Anas platyrhynchos", photos=[{"id": str(other)}])
    guide.write_text("const vireoGuide = " + json.dumps({"families": [], "others": [row]}) + ";\n")
    with pytest.raises(ValueError, match="Check the catalog"):
        feedback.sync_published(data, db.species_curation, guide)


def test_publication_preference_expires_the_old_preparation_even_if_weights_stay_the_same():
    from photo_preparation import _ranking

    photos = [{"id": 1}, {"id": 2}]
    before = _ranking({}, photos)
    saved = _ranking({"best_decision": {"kind": "publication", "photo_id": 1}}, photos)
    replaced = _ranking({"best_decision": {"kind": "publication", "photo_id": 2}}, photos)
    assert len({before, saved, replaced}) == 3
