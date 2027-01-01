"""Which photos the Website page offers to measure for an unmeasured species."""

import json

import pytest
from db import Database
from services import photo_ingest, workspace_folders
from services.website_contenders import MEASURE_ONLY, PER_MOMENT, PER_SPECIES, choose, likeliest


def _photo(pid, day="2026-05-01", *, flag="none", rating=0, located=True, offline=False, detail=None):
    return {"id": pid, "timestamp": f"{day}T09:00:00", "flag": flag, "rating": rating,
            "animal_located": located, "offline": offline, "subject_detail": detail}


def test_picks_and_rated_photos_come_before_larger_animals():
    photos = [[_photo(1)], [_photo(2, rating=4)], [_photo(3, flag="flagged")], [_photo(4)]]
    assert likeliest(photos, {1: .1, 4: .3}) == [3, 2, 4, 1]


def test_every_day_gets_a_turn_before_a_second_moment():
    busy = [[_photo(pid)] for pid in range(1, 31)]
    quiet = [[_photo(100, "2024-02-02")], [_photo(101, "2024-02-02")]]
    sizes = {**{pid: .5 for pid in range(1, 31)}, 100: .01, 101: .02}
    chosen = likeliest([*busy, *quiet], sizes)
    assert len(chosen) == PER_SPECIES
    assert chosen[:4] == [1, 101, 2, 100]


def test_a_long_burst_gives_only_a_few_frames():
    burst = [_photo(pid) for pid in range(1, 41)]
    assert likeliest([burst], {pid: pid / 100 for pid in range(1, 41)}) == [40, 39, 38]
    assert PER_MOMENT == 3


@pytest.fixture
def db(tmp_path):
    with Database(str(tmp_path / "vireo.db")) as db:
        yield db


def _boxes(db, photo_id, *boxes):
    db.detections.save(photo_id, [
        {"box": {"x": 0, "y": 0, "w": w, "h": h}, "confidence": confidence, "category": "animal"}
        for w, h, confidence in boxes
    ], detector_model="megadetector-v6")


def test_choose_names_the_species_it_cannot_measure(db, tmp_path):
    folder = workspace_folders.add_folder(db, str(tmp_path), name="shoot")
    small, large, whole = (photo_ingest.add_photo(
        db, folder_id=folder, filename=f"{name}.jpg", extension=".jpg", file_size=1, file_mtime=1.0,
        timestamp="2026-05-01T09:00:00") for name in ("small", "large", "whole"))
    _boxes(db, small, (.1, .1, .9))
    _boxes(db, large, (.5, .5, .9), (.1, .1, .95))
    # A box around the whole frame is not a large animal.
    _boxes(db, whole, (1, 1, .9))
    db.commit()

    found = choose(db, [
        ("Osprey", [[_photo(small)], [_photo(large)], [_photo(whole)], [_photo(900, detail=40.0)]]),
        ("Heron", [[_photo(901, located=False)]]),
        ("Gull", [[_photo(902, offline=True)]]),
    ])
    assert found["photo_ids"] == [large, small, whole]
    assert (found["species"], found["no_animal"], found["offline"]) == (1, ["Heron"], ["Gull"])
    assert json.loads(json.dumps(found["process"])) == MEASURE_ONLY


def test_a_photo_of_two_species_is_measured_once(db):
    found = choose(db, [("Osprey", [[_photo(1)]]), ("Heron", [[_photo(1)]])])
    assert found["photo_ids"] == [1] and found["species"] == 2


def test_route_takes_a_publish_request_and_plans_a_run_that_only_measures(app_and_db):
    app, db = app_and_db
    client = app.test_client()
    request = {"species_preset": "highlights", "photos_per_species": 1,
               "include_life_list": True, "include_highlights": True}
    response = client.post("/api/website/contenders", json=request)
    assert response.status_code == 200, response.get_json()
    found = response.get_json()
    assert set(found) == {"photo_ids", "species", "no_animal", "offline", "process"}

    photo_id = db.conn.execute("SELECT MIN(id) FROM photos").fetchone()[0]
    plan = client.post("/api/pipeline/plan", json={
        **found["process"], "photo_ids": [photo_id], "describe_run": True}).get_json()
    assert plan["run"]["photo_count"] == 1 and plan["run"]["models"] == []
    assert plan["stages"]["Classify"]["state"] != "will-run"
    assert plan["stages"]["Group"]["state"] != "will-run"

    refused = client.post("/api/website/contenders", json={"include_life_list": True, "include_highlights": True})
    assert refused.status_code == 400
