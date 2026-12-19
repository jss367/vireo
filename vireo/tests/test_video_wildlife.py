import json
from contextlib import nullcontext

import pytest
from PIL import Image
from repositories.videos import get_clip, list_clips
from video_import import import_videos
from video_wildlife import sample_times
from wait import wait_for_job_via_client


def test_sample_budget():
    assert sample_times(0.1) == [0]
    assert sample_times(3) == [0, 1, 2]
    assert len(sample_times(3600)) == 120
    with pytest.raises(ValueError):
        sample_times(None)


def test_wildlife_suggestions(app_and_db, tmp_path, monkeypatch):
    import detector
    import models
    import video_wildlife

    app, db = app_and_db
    source = tmp_path / "bird.mov"
    source.write_bytes(b"clip")
    monkeypatch.setattr("video_import.probe_video", lambda path: {"duration": 3})
    import_videos(db, [tmp_path])
    image = tmp_path / "sample.png"
    Image.new("RGB", (128, 128), "green").save(image)
    monkeypatch.setattr(video_wildlife, "video_frame", lambda *a, **kw: image.read_bytes())
    monkeypatch.setattr(models, "get_active_model", lambda: {"id": "test"})

    class Classifier:
        def classify(self, crop, threshold):
            return [{"species": "Osprey", "score": 0.76}]

    monkeypatch.setattr(video_wildlife, "_classifier", lambda model: nullcontext(Classifier()))
    monkeypatch.setattr(detector, "detect_animals", lambda path: [
        {"category": "animal", "confidence": 0.97, "box": {"x": 0.1, "y": 0.1, "w": 0.5, "h": 0.5}},
        {"category": "person", "confidence": 0.95},
    ])
    client = app.test_client()
    item, = list_clips(db)
    url = f"/api/videos/{item['id']}/analysis?v={item['version']}"
    response = client.post(url, json={})
    assert response.status_code == 200, response.data
    job = wait_for_job_via_client(client, response.json["job_id"])
    assert job["pausable"]
    assert job["status"] == "completed", job.get("errors")
    result = client.get(url).json
    assert len(result["moments"]) == 3
    assert result["picks"] == [0]
    assert result["moments"][1]["subjects"][0]["species"] == "Osprey"
    assert json.loads(get_clip(db, item["id"])["review"])["keywords"] == []
    source.write_bytes(b"new")
    import_videos(db, [tmp_path])
    assert get_clip(db, item["id"])["analysis"] is None
