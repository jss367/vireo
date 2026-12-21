"""Short tracks use visual evidence even when nearby birds have the same name."""

from pathlib import Path

import numpy as np
import pipeline
import pytest
from PIL import Image
from reviewer_helpers import confirmed_reviewer_box
from services import workspace_folders
from services.import_tracks import assemble


def sample(index, x=50, *, noise=42, mask=None, stamp=None):
    pixels = np.zeros((120, 240), dtype=np.uint8)
    pixels[30:70, x:x+40] = np.random.default_rng(noise).integers(0, 255, (40, 40))
    region = dict(id=index, x=x/240, y=.25, w=40/240, h=40/120,
                  visual={"version": str(index), "mask_shape": mask})
    return {"id": index, "timestamp": stamp or f"2026-01-01T00:00:00.{index:03d}", "regions": [region]}, pixels


def test_drift_gaps_singletons_and_references():
    first = sample(1)
    assert assemble([first])["links"] == 0
    assert assemble([first, sample(2, 80), sample(3, 110)])["links"] == 1
    assert assemble([first, sample(2, 65), sample(3, 80)])["links"] == 2
    assert assemble([first, sample(2, stamp="2026-01-01T00:00:02")])["links"] == 0
    assert assemble([sample(1, mask="ffff"), sample(2, mask="003f")])["links"] == 0
    assert assemble([first, ({"id": 2, "regions": []}, None), sample(3)])["links"] == 0


@pytest.mark.parametrize("problem", ["wave", "sand", "reflection", "split", "unverified"])
def test_ambiguous_surface_and_occlusion(problem):
    frame, pixels = sample(2, 80)
    if problem == "wave":
        pixels[35:65, 90:110] = 0
    if problem == "sand":
        pixels[:] = np.random.default_rng(7).integers(1, 255, pixels.shape)
    if problem == "reflection":
        pixels = np.maximum(pixels, sample(2, 20)[1])
    if problem == "split":
        frame["regions"].append(dict(frame["regions"][0], id=3, x=.4))
    if problem == "unverified":
        frame["regions"][0].pop("visual")
    assert assemble([sample(1), (frame, pixels)])["links"] == 0


def flock(index, x, y):
    first, a = sample(index, x)
    second, b = sample(index+100, y, noise=20)
    first["regions"].extend(second["regions"])
    return first, np.maximum(a, b)


def test_flock_pan_arrival_and_crossing():
    assert assemble([flock(1, 45, 130), flock(2, 60, 145)])["links"] == 2
    assert assemble([sample(1), flock(2, 60, 145)])["links"] == 1
    assert assemble([flock(1, 50, 94), flock(2, 94, 50)])["links"] == 0


def test_import_originals_are_opt_in_and_versioned(app_and_db, tmp_path):
    app, db = app_and_db
    folder = workspace_folders.add_folder(db, str(tmp_path), name="Track")
    ids = []
    for index in range(1, 4):
        frame, pixels = sample(index, 45+index*5)
        path = tmp_path / f"{index}.png"
        Image.fromarray(pixels).convert("RGB").save(path)
        pid = db.conn.execute("INSERT INTO photos(folder_id,filename,extension,timestamp) VALUES(?,?,?,?)",
                              (folder, path.name, ".png", frame["timestamp"])).lastrowid
        db.commit()
        confirmed_reviewer_box(db, pid, {k: frame["regions"][0][k] for k in "xywh"})
        ids.append(pid)
    cid = db.collections.add_import("Burst", ids)
    db.commit()
    pipeline.save_results_raw({"encounters": [{"photo_ids": ids, "bursts": [ids]}]},
                              str(Path(db._db_path).parent), db.active_workspace_id)
    client = app.test_client()
    path = "/api/review/imports"
    scope = {"expected_workspace_id": db.active_workspace_id, "run_key": "originals"}
    client.post(path, json={**scope, "collection_ids": [cid], "tasks": ["quality", "species"]})
    params = {**scope, "task": "quality"}
    group, = client.get(path + "/queue", query_string=params).json["groups"]
    params["group_key"] = group["key"]
    assert "proposals" not in client.get(path + "/queue", query_string=params).json
    params["proposals"] = 1
    before = client.get(path + "/queue", query_string=params).json["proposals"]
    assert before["tracking"]["links"] == 2
    species = client.get(path + "/queue", query_string={**scope, "task": "species"}).json
    detail = client.get(path + "/queue", query_string={**scope, "task": "species", "proposals": 1,
                                                       "group_key": species["groups"][0]["key"]}).json
    assert detail["proposals"]["species"]["unresolved"] == 3
    (tmp_path / "2.png").unlink()
    after = client.get(path + "/queue", query_string=params).json["proposals"]
    assert after["tracking"]["links"] == 0
    assert after["version"] != before["version"]
    assert client.get(path, query_string=scope).json["revision"] == 0
