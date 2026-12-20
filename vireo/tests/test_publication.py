"""Publication ranks the complete eligible set and compares actual rendered variants."""
from types import SimpleNamespace
from unittest.mock import Mock

import publication
import pytest
from PIL import Image
from publication import Candidate, Publication, Version
from publication_quality import Appearance, measure, native_focus, projected

BOX = {"x": .4, "y": .4, "w": .2, "h": .2}


def _entry(*ids):
    return {"species": "Blue Jay", "photos": [
        {"id": pid, "filename": f"{pid}.jpg", "timestamp": "2020-01-01T12:00:00"} for pid in ids
    ]}


def _fake_run(monkeypatch, *, scores=None):
    def rows(ids):
        return {pid: {"flag": "none", "quality_score": None if scores is None else scores[pid],
                      "folder_path": "/photos", "filename": f"{pid}.jpg", "id": pid} for pid in ids}

    def detections(db, ids, floor):
        return {pid: [{**BOX, "category": "animal", "detector_model": "MDV6"}] for pid in ids}

    monkeypatch.setattr(publication.detection_store, "get_detections_for_photos", detections)
    db = SimpleNamespace(photos=SimpleNamespace(review_rows=rows))
    run = Publication(db, "/cache", {})
    monkeypatch.setattr(run, "_focus", lambda *args: None)
    return run


def _render(score):
    return Version(Appearance(score, 500, 0, 1), None, False)


def test_thousand_unmeasured_photos_late_winner_and_bounded_finalists(monkeypatch):
    run = _fake_run(monkeypatch)
    seen = []

    def probe(row, boxes, **kwargs):
        seen.append(row["id"])
        return row["id"] / 1000, BOX, False

    monkeypatch.setattr(publication, "_probe", probe)
    render = Mock(side_effect=lambda c: _render(.95 if c.pid == 999 else .6))
    monkeypatch.setattr(run, "_version", render)
    assert run.choose(_entry(*range(1, 1001)))[0]["id"] == 999
    assert seen == list(range(1, 1001))
    assert run.probed == 1000 and render.call_count == 6
    assert run.changed == ["Blue Jay — 1.jpg → 999.jpg"]


def test_distinct_moments_and_saved_edits_reach_the_finalists():
    photos = _entry(*range(12))["photos"]
    photos[10]["edit_recipe"] = {"rotation": 90}
    photos[11]["timestamp"] = "2020-02-02T12:00:00"
    finalists = publication._shortlist([Candidate(p, 1 - p["id"] / 12, BOX) for p in photos], 1)
    assert {0, 1, 10, 11} <= {c.pid for c in finalists}


def test_explicit_choices_keep_precedence_and_true_ties_do_not_fall_through(monkeypatch):
    run = _fake_run(monkeypatch, scores={1: .5, 2: .5, 3: .9})
    entry = _entry(1, 2, 3)
    monkeypatch.setattr(run, "_version", lambda c: _render(c.priority))
    assert run.choose(entry, cover=2)[0]["id"] == 2
    entry["photos"][0]["is_highlighted"] = True
    assert run.choose(entry)[0]["id"] == 1
    entry["best_decision"] = {"kind": "tie", "tied_photo_ids": [1, 2]}
    assert not run.choose(entry)
    assert any("indistinguishable" in s for s in run.review)
    entry["photos"][0].pop("is_highlighted")
    entry.pop("best_decision")
    entry["photos"][1]["flag"] = "flagged"
    assert run.choose(entry)[0]["id"] == 2


def test_look_past_failed_shortlist_and_exclude_non_subjects(monkeypatch):
    run = _fake_run(monkeypatch, scores={i: 1 - i / 20 for i in range(10)})
    entry = _entry(*range(10))
    entry["photos"][0]["scored_on_other_subject"] = True
    entry["photos"][1]["empty_subject_mask"] = True

    def render(candidate):
        assert candidate.pid >= 2
        if candidate.pid < 8:
            raise OSError("source unavailable")
        return _render(.8)

    monkeypatch.setattr(run, "_version", render)
    assert run.choose(entry)[0]["id"] == 8


def test_uncertain_and_cancelled_comparisons_never_choose_the_first_id(monkeypatch):
    run = _fake_run(monkeypatch)
    monkeypatch.setattr(publication, "_probe", lambda *args, **kwargs: None)
    assert run.choose(_entry(1, 2)) == []
    assert run.unavailable == 2
    run.checkpoint = Mock(side_effect=InterruptedError("cancel"))
    with pytest.raises(InterruptedError):
        run.choose(_entry(1, 2))


def test_new_crop_must_keep_subject_and_avoid_new_clipping(monkeypatch):
    run = _fake_run(monkeypatch)
    original = _render(.6)
    cropped = {"crop": {"x": .5, "y": .2, "w": .4, "h": .6}, "adjustments": {"exposure": .5}}
    box = projected(BOX, cropped)
    with Image.new("RGB", (400, 300), "white") as image:
        clipped = measure(image, box)
        assert clipped.visible == pytest.approx(.5) and not clipped.usable
    monkeypatch.setattr(run, "_measure", Mock(side_effect=[
        Appearance(.99, 500, 0, .5), Appearance(.8, 500, .25, 1), Appearance(.9, 500, 0, .5),
    ]))
    assert run._compare_edits({}, {}, BOX, original, cropped) == original
    monkeypatch.setattr(run, "_measure", Mock(side_effect=[
        Appearance(.99, 500, 0, .5), Appearance(.7, 500, 0, 1), Appearance(.6, 500, 0, 1),
    ]))
    result = run._compare_edits({}, {}, BOX, original, cropped)
    assert result.automatic and "crop" not in result.recipe


def test_native_focus_respects_eye_setting_confidence_and_region(monkeypatch):
    import keypoints

    monkeypatch.setattr(keypoints, "weights_status", lambda _: "ready")
    points = Mock(return_value=[
        {"name": "left_eye", "x": 20, "y": 20, "conf": .9},
        {"name": "right_eye", "x": 200, "y": 150, "conf": .2},
    ])
    monkeypatch.setattr(keypoints, "detect_keypoints", points)
    with Image.new("RGB", (400, 300)) as image:
        assert not native_focus(image, BOX, "Aves", {})[1]
        points.assert_not_called()
        enabled = {"eye_detect_enabled": True}
        assert not native_focus(image, BOX, "Aves", enabled)[1]
        points.return_value[1]["conf"] = .9
        assert native_focus(image, BOX, "Aves", enabled)[1]


def test_publication_leaves_room_for_tail_and_keeps_two_thousand_source_pixels():
    from edit_suggestion_rules import SubjectPlan, propose_crop

    primary = dict(x=.444, y=.363, w=.211, h=.321)
    plan = SubjectPlan(box=primary, single=True)
    framing, _ = propose_crop(plan, (), (8280, 5520), (.446, .369, .650, .690), publication=True)
    crop = framing["crop"]
    # A diagonal tail behind a branch extends beyond both the detection and the mask.
    assert crop["y"] + crop["h"] >= .93
    assert crop["x"] + crop["w"] >= .90
    assert crop["w"] == pytest.approx(crop["h"], abs=.001)
    distant = SubjectPlan(box=dict(x=.46, y=.36, w=.036, h=.028), single=True)
    wider, _ = propose_crop(distant, (), (8280, 5520), publication=True)
    assert max(wider["output_pixels"]) == 2000
    assert propose_crop(distant, (), (1800, 1200), publication=True)[0] is None


def test_projected_mask_meters_the_dark_bird_instead_of_bright_sand():
    from publication_quality import projected_mask

    with Image.new("L", (200, 200)) as mask, Image.new("RGB", (100, 100), "white") as photo:
        mask.paste(255, (90, 90, 110, 110))
        photo.paste((20, 20, 20), (40, 40, 60, 60))
        recipe = {"crop": dict(x=.25, y=.25, w=.5, h=.5)}
        region = projected_mask(mask, recipe, photo.size)
        box = projected(BOX, recipe)
        assert measure(photo, box).median > 200
        assert measure(photo, box, foreground=region).median == 20
