"""Nearby frames guide a search. Only the middle frame can supply its result."""

from unittest.mock import MagicMock

import detector
import pytest
from classify_job.detection import _stored_detection_list
from focus_point import FocusArea
from neighbor_search import BASE, MODEL, search_windows
from PIL import Image
from pipeline_stages.neighbor_search import search_neighbors
from services import subject_verdicts
from test_candidate_subjects import _detect, _photo, _region
from test_candidate_subjects import db as catalog

db = catalog
BOX = {"x": .33, "y": .4, "w": .1, "h": .12}


def _sequence():
    photos = [dict(id=i, timestamp=f"2026-12-27T10:00:00.{i}", folder_id=1) for i in range(3)]
    anchor = dict(category="animal", detector_model=BASE, confidence=.9,
                  box_x=.3, box_y=.4, box_w=.1, box_h=.12)
    return photos, {0: [anchor], 1: [], 2: [dict(anchor, box_x=.36)]}


def test_aim_between_anchors_only_in_a_short_unambiguous_gap():
    photos, boxes = _sequence()
    [(target, window)] = search_windows(photos, boxes, .2, 1)
    assert target == photos[1]
    assert window.x == pytest.approx(.38)
    for change in ({"folder_id": 2}, {"timestamp": None}, {"camera_model": "different"},
                   {"timestamp": "2026-12-27T10:00:02.1"}):
        assert not list(search_windows([photos[0], photos[1] | change, photos[2]], boxes, .2, 1))
    for change in ({"confidence": .39}, {"box_x": .8}, {"category": "person"}, {"detector_model": MODEL}):
        assert not list(search_windows(photos, boxes | {2: [boxes[2][0] | change]}, .2, 1))
    assert not list(search_windows(photos, boxes | {1: boxes[0]}, .2, 1))
    assert not list(search_windows(photos, {0: boxes[0], 2: boxes[2]}, .2, 1))


@pytest.mark.parametrize("category, confidence, x, accepted", [
    ("animal", .68, .33, True), ("animal", .23, .33, False), ("animal", .8, .7, False),
    ("person", .9, .33, False),
])
def test_requires_local_evidence_and_keeps_actual_coordinates(monkeypatch, category, confidence, x, accepted):
    image = Image.new("RGB", (100, 80), "green")
    image.info["vireo_subject_frame_id"] = "d" * 64
    monkeypatch.setattr(detector, "_load_frame", lambda *args: image)
    monkeypatch.setattr(detector, "is_blank_frame", lambda img: False)
    monkeypatch.setattr(detector, "_get_session", MagicMock())
    answer = _region(category, confidence, BOX | {"x": x})
    crop = MagicMock(side_effect=[[], [answer]])
    monkeypatch.setattr(detector, "_focus_crop", crop)
    result = detector.detect_near_neighbors("bird.jpg", FocusArea(.41, .46, .1, .12))
    assert result == ([answer | {"frame_id": "d" * 64}] if accepted else [])
    assert crop.call_args.kwargs["lift_shadows"]


@pytest.mark.parametrize("mode", ["empty", "whole", "rejected", "miss", "cancel", "unreadable"])
def test_neighbor_search_is_separate_from_the_portable_run(db, tmp_path, monkeypatch, mode):
    photos, boxes = _sequence()
    for p in photos:
        name = f"test-{p['id']}.jpg"
        Image.new("RGB", (96, 64), "green").save(tmp_path / name)
        row = _photo(db, name)
        p.update(row, file_size=100, file_mtime=1.0, timestamp=p["timestamp"])
    left, middle, right = photos
    pid = middle["id"]
    _detect(db, left, [_region("animal", .9, BOX)])
    _detect(db, right, [_region("animal", .9, BOX)])
    full_frame = _region("animal", .9, dict(x=0, y=0, w=1, h=1))
    region_ids = _detect(db, middle, [full_frame] if mode in ("whole", "rejected") else [])
    if mode == "rejected":
        subject_verdicts.set_subject_verdict(db, region_ids[0], "not_animal")
    original = db.model_runs.detector_run_identity(pid, BASE)
    boxes = {p["id"]: _stored_detection_list(db, p["id"], 0) for p in photos}
    stopped = False

    def detect(path, window):
        nonlocal stopped
        stopped = mode == "cancel"
        if mode == "unreadable":
            return None
        return [] if mode == "miss" else [_region("animal", .74, BOX)]

    search = MagicMock(side_effect=detect)
    monkeypatch.setattr(detector, "detect_near_neighbors", search)

    def run():
        return search_neighbors(db, photos, {db.folder_id: str(tmp_path)}, boxes, .2, 1, lambda: stopped)

    hits = run()
    assert original == db.model_runs.detector_run_identity(pid, BASE)
    assert not run()
    if mode in ("whole", "empty"):
        assert hits == {pid}
        (new,) = db.detections.get(pid, .2, MODEL)
        assert boxes[pid][-1]["id"] == new["id"]
        assert db.subjects.primary_state(pid)["detection_id"] == new["id"]
        assert not db.predictions.get_rows(photo_ids=[pid])
    else:
        assert not hits and not db.detections.get(pid, 0, MODEL)
        if mode != "miss":
            assert not db.model_runs.detector_run_identity(pid, MODEL)
    assert search.call_count == {"unreadable": 2, "rejected": 0}.get(mode, 1)
