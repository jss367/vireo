"""Publication ranks the complete eligible set and compares actual rendered variants."""
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import Mock

import publication
import pytest
from edit_quality import measure_edit
from PIL import Image
from publication import Candidate, Publication, Version
from publication_quality import FULL, Appearance, Pose, framed_subject, measure, native_focus, projected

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
    monkeypatch.setattr(publication.edit_suggestions, "off_focus_note", lambda db, pid: None)
    db = SimpleNamespace(photos=SimpleNamespace(review_rows=rows),
                         photo_versions=SimpleNamespace(publication_copies=lambda ids: {}))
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
    original = _render(.6).appearance
    cropped = {"crop": {"x": .5, "y": .2, "w": .4, "h": .6}, "adjustments": {"exposure": .5}}
    box = projected(BOX, cropped)
    with Image.new("RGB", (400, 300), "white") as image:
        clipped = measure(image, box)
        assert clipped.visible == pytest.approx(.5) and not clipped.usable
        evidence = measure_edit(image, BOX)
    better = replace(evidence, middle=115., highlights=0.)
    tone = {"adjustments": cropped["adjustments"]}
    # A high-scoring edit is still ineligible when clipping or losing
    # subject area. Also exercise both crop-only and crop-plus-tone.
    monkeypatch.setattr(run, "_measure", Mock(side_effect=[
        (Appearance(.9, 500, .25, 1), better), (Appearance(.9, 500, 0, .5), better),
    ]))
    args = ({}, {}, BOX, original, evidence, [tone], cropped["crop"], None, None)
    assert run._compare_edits(*args) is None
    monkeypatch.setattr(run, "_measure", Mock(side_effect=[
        (Appearance(.5, 500, 0, 1), better), (Appearance(.9, 500, 0, .5), better),
        (Appearance(.95, 500, 0, 1, frame_clipping=.03), better),
    ]))
    assert run._compare_edits(*args) == tone


def test_cropped_tone_cannot_spend_the_clipping_removed_by_the_crop(monkeypatch):
    run = _fake_run(monkeypatch)
    with Image.new("RGB", (400, 300), "gray") as image:
        evidence = measure_edit(image, BOX)
    original = Appearance(.6, 500, 0, 1, frame_clipping=.4)
    clean = replace(original, frame_clipping=.01)
    tone = {"adjustments": {"exposure": .5}}
    crop = {"x": .25, "y": .25, "w": .5, "h": .5}
    # Cropping removes a white border. Adding the tone to that crop
    # clips the remaining background despite improving the subject.
    dim = replace(evidence, middle=30, shadows=.2)
    monkeypatch.setattr(run, "_measure", Mock(side_effect=[
        (original, replace(evidence, middle=70)),
        (clean, dim),
        (replace(clean, frame_clipping=.2), replace(evidence, middle=85, area=.25)),
    ]))
    assert run._compare_edits({}, {}, BOX, original, dim, [tone], crop, None, None) == tone


def _crop_trials(monkeypatch, original, *renders, tone=None, source=None):
    """The winning edit when each trial renders in turn as ``renders``."""
    run = _fake_run(monkeypatch)
    with Image.new("RGB", (400, 300), "gray") as image:
        evidence = replace(measure_edit(image, BOX), **(source or {}))
    monkeypatch.setattr(run, "_measure", Mock(side_effect=[
        (appearance, replace(evidence, **changes)) for appearance, changes in renders]))
    return run._compare_edits({}, {}, BOX, original, evidence, [tone] if tone else [], CROP, None, None)


CROP = {"x": .25, "y": .25, "w": .5, "h": .5}
PLAIN = {"version": 1, "crop": CROP}


def test_crop_is_used_when_the_photo_looks_better_with_the_animal_larger(monkeypatch):
    original = Appearance(.5, 500, 0, 1, frame_clipping=.5)
    # The animal's tones are as they were, and blank sky is a larger share of
    # the tighter frame. Neither is a reason to leave the bird a speck.
    larger = Appearance(.6, 500, 0, 1, frame_clipping=.85)
    assert _crop_trials(monkeypatch, original, (larger, {})) == PLAIN
    barely = replace(larger, score=.51)
    assert _crop_trials(monkeypatch, original, (barely, {})) is None
    cut = replace(larger, visible=.9)
    assert _crop_trials(monkeypatch, original, (cut, {})) is None


def test_tone_has_to_improve_the_cropped_photo_to_join_the_crop(monkeypatch):
    original, larger = Appearance(.5, 500, 0, 1), Appearance(.6, 500, 0, 1)
    tone = {"adjustments": {"exposure": .5}}
    dark, lit = {"middle": 40.}, {"middle": 110.}
    refused = (replace(larger, clipping=.3), lit)
    both = _crop_trials(monkeypatch, original, (replace(original, score=.52), lit), (larger, dark),
                        (replace(larger, score=.7), lit), tone=tone, source=dark)
    assert both == {**tone, "crop": CROP}
    # A tone that clips the crop leaves a choice between the two edits.
    trials = [(replace(original, score=.9), lit), (larger, dark), refused]
    assert _crop_trials(monkeypatch, original, *trials, tone=tone, source=dark) == tone
    trials[0] = (replace(original, score=.52), lit)
    assert _crop_trials(monkeypatch, original, *trials, tone=tone, source=dark) == PLAIN


def test_a_crop_is_judged_without_the_brightness_it_cannot_change(monkeypatch):
    original = Appearance(.58, 500, 0, 1, light=.24)
    # The same bird reads darker at its larger size. Its frame is still better.
    larger = Appearance(.6, 500, 0, 1, light=.21)
    assert _crop_trials(monkeypatch, original, (larger, {})) == PLAIN
    # A brighter reading alone is no reason to crop.
    brighter = Appearance(.62, 500, 0, 1, light=.27)
    assert _crop_trials(monkeypatch, original, (brighter, {})) is None


def test_light_is_the_part_of_the_score_that_follows_the_subjects_tones():
    with Image.new("RGB", (400, 300), (119, 119, 119)) as mid, Image.new("RGB", (400, 300), (40, 40, 40)) as dark:
        good, poor = measure(mid, BOX), measure(dark, BOX)
    assert good.light == pytest.approx(.24)
    assert poor.light < good.light
    assert poor.framing_score == pytest.approx(good.framing_score)


@pytest.mark.parametrize(("look", "kept"), [(.7, True), (.62, False)])
def test_a_gentler_tone_keeps_the_crop_when_the_best_tone_washes_it_out(monkeypatch, look, kept):
    run = _fake_run(monkeypatch)
    strong, gentle = {"adjustments": {"exposure": 2.4}}, {"adjustments": {"exposure": .4}}
    with Image.new("RGB", (400, 300), "gray") as image:
        dark = replace(measure_edit(image, BOX), middle=40.)
    original, larger = Appearance(.5, 500, 0, 1), Appearance(.6, 500, 0, 1)
    renders = Mock(side_effect=[
        (replace(original, score=.65), replace(dark, middle=110.)),
        (replace(original, score=.55), replace(dark, middle=60.)),
        (larger, dark),
        (replace(larger, clipping=.3), replace(dark, middle=110.)),
        (replace(larger, score=look), replace(dark, middle=60.)),
    ])
    monkeypatch.setattr(run, "_measure", renders)
    winner = run._compare_edits({}, {}, BOX, original, dark, [strong, gentle], CROP, None, None)
    assert winner == ({**gentle, "crop": CROP} if kept else strong)
    assert renders.call_count == 5


def test_every_tone_that_passed_gets_a_turn_on_the_crop(monkeypatch):
    run = _fake_run(monkeypatch)
    tones = [{"adjustments": {"exposure": value}} for value in (2.4, 1.2, .4)]
    with Image.new("RGB", (400, 300), "gray") as image:
        dark = replace(measure_edit(image, BOX), middle=40.)
    original, larger = Appearance(.5, 500, 0, 1), Appearance(.6, 500, 0, 1)
    full, closer = (replace(original, score=.65), replace(original, score=.55)), larger
    renders = Mock(side_effect=[
        (full[0], replace(dark, middle=110.)), (full[1], replace(dark, middle=70.)),
        (full[1], replace(dark, middle=60.)), (closer, dark),
        (replace(closer, clipping=.3), replace(dark, middle=110.)),
        # The second tone edits the crop better but leaves the worse photo.
        (replace(closer, score=.62), replace(dark, middle=70.)),
        (replace(closer, score=.7), replace(dark, middle=60.)),
    ])
    monkeypatch.setattr(run, "_measure", renders)
    winner = run._compare_edits({}, {}, BOX, original, dark, tones, CROP, None, None)
    assert winner == {**tones[2], "crop": CROP}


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


def test_saved_crop_frames_the_subject_when_the_box_spans_the_frame():
    whole = {"x": .001, "y": .001, "w": .994, "h": .999}
    recipe = {"crop": {"x": .42, "y": 0., "w": .525, "h": .525}}
    with Image.new("RGB", (400, 400), "gray") as image:
        # Projecting the whole-frame box reads as 72% of the subject cut away.
        assert measure(image, projected(whole, recipe)).visible == pytest.approx(.276, abs=.01)
        framed = projected(framed_subject(whole, recipe), recipe)
        assert framed == pytest.approx({"x": 0., "y": 0., "w": 1., "h": 1.})
        assert measure(image, framed).visible == 1
    # A located subject, an unedited photo and a geometry edit keep the box.
    assert framed_subject(BOX, recipe) == BOX
    assert framed_subject(whole, None) == whole
    assert framed_subject(whole, {**recipe, "rotation": 90}) == whole


@pytest.mark.parametrize("virtual_copy", [False, True])
def test_tight_crop_keeps_source_detection_evidence(monkeypatch, virtual_copy):
    import numpy as np

    run = _fake_run(monkeypatch)
    pixels = np.tile(np.array([55, 55, 180, 180], dtype=np.uint8), (200, 50))
    monkeypatch.setattr(publication, "load_export_image", lambda *a, **kw: Image.fromarray(pixels).convert("RGB"))
    photo = {"id": 1, "exif_data": "{}"}
    folder = {"id": 1, "path": "/photos"}
    crop = dict(x=.2, y=.2, w=.6, h=.6)

    def render(box, **geometry):
        saved = {"version": 1, "crop": crop, **geometry}
        candidate = Candidate(photo, .5, box, copies=(saved,) if virtual_copy else ())
        if virtual_copy:
            version = run._compare_copies(candidate, photo, folder, None, _render(.1))
        else:
            version = run._best_render(candidate, photo, folder, saved, None)
        assert version.recipe == saved and version.from_copy == virtual_copy
        assert version.appearance.visible == 1
        return version.appearance

    # All fill the crop. Only the mappable detection earns full size and
    # uncapped detail credit. Neither change alone accounts for the gain.
    located = render(crop)
    missing = render(None)
    assert render(FULL) == missing
    assert render(dict(x=.01, y=.01, w=.98, h=.98)) == missing
    assert render(crop, rotation=90) == missing
    assert located.score > missing.score + .18
    assert located.identification_score > missing.identification_score + .23


def _unprocessed(monkeypatch):
    run = _fake_run(monkeypatch)
    run.db.subjects = SimpleNamespace(focus_point=Mock(return_value="AF"))
    monkeypatch.setattr(publication.detection_store, "get_detections_for_photos", lambda *args: {})
    monkeypatch.setattr(publication.detection_store, "get_detections", Mock(return_value=[]))
    monkeypatch.setattr(publication.detector, "MEGADETECTOR_ONNX_PATH", __file__)
    monkeypatch.setattr(publication.detector, "preview_animals", Mock(return_value=[]))
    monkeypatch.setattr(publication.detector, "retry_preview_animals", Mock(return_value=[]))
    monkeypatch.setattr(publication, "load_image", Mock(side_effect=lambda *a, **kw: Image.new("RGB", (100, 60))))
    return run


@pytest.mark.parametrize(("confidence", "views", "expected"), [
    (.7, 1, "crop"), (.32, 2, "measure"), (.32, 1, "skip"),
])
def test_second_look_only_once_and_weak_agreement_never_authorizes_crop(monkeypatch, confidence, views, expected):
    run = _unprocessed(monkeypatch)
    run.identification = True
    retry = publication.detector.retry_preview_animals
    retry.return_value = [{"box": BOX, "confidence": confidence, "views": views}]
    meter = Mock(return_value=Appearance(.82, 500, 0, 1))
    monkeypatch.setattr(publication, "measure", meter)
    photos = _entry(9)["photos"]
    candidates = run._candidates(photos, False)
    assert candidates == run._candidates(photos, False)
    assert [call.kwargs["max_size"] for call in publication.load_image.call_args_list] == [960, 2560]
    run.db.subjects.focus_point.assert_called_once_with(9)
    assert retry.call_count == 1 and retry.call_args.kwargs["focus"] == "AF"
    prep = run.summary([])
    assert prep["retried"] == 1 and prep["recovered"] == len(candidates)
    if expected == "skip":
        assert not candidates and not meter.called
        assert prep["unmeasured"] == 1
        assert prep["unmeasured_reasons"] == {"Could not locate the animal reliably": 1}
    else:
        assert candidates[0].priority == .82 and candidates[0].box == BOX
        assert candidates[0].detected == (expected == "crop")
        assert meter.call_args.kwargs["identification"] is True
        assert not prep["unmeasured"] and not prep["unmeasured_reasons"]
        assert "Measured 1 of 1" in prep["measurement_note"]


def test_preparation_never_retries_strong_saved_or_rejected_subjects(monkeypatch):
    run = _unprocessed(monkeypatch)
    row = run.db.photos.review_rows([1, 2, 3, 4])
    publication.detector.preview_animals.return_value = [{"box": BOX, "confidence": .8}]
    assert run._sample(row[1], [BOX])
    assert run._sample(row[2], [])
    publication.detection_store.get_detections.return_value = [{"subject_verdict": "not_animal"}]
    assert run._sample(row[3], []) is None
    publication.detection_store.get_detections.assert_called_with(run.db, 3, min_conf=0, include_rejected=True)
    publication.detection_store.get_detections.return_value = []
    monkeypatch.setattr(publication.detector, "MEGADETECTOR_ONNX_PATH", __file__ + ".missing")
    assert run._sample(row[4], []) is None
    assert publication.detector.preview_animals.call_count == 1
    publication.detector.retry_preview_animals.assert_not_called()
    assert run.summary([])["unmeasured_reasons"] == {
        "No eligible saved animal region": 1, "Animal detector not installed": 1,
    }


def test_second_look_honors_workspace_floor_and_ambiguous_framing(monkeypatch):
    run = _unprocessed(monkeypatch)
    run.floor = .65
    retry = publication.detector.retry_preview_animals
    retry.return_value = [{"box": BOX, "confidence": .88}, {"box": {**BOX, "x": .1}, "confidence": .78}]
    _, box, crop = run._sample(run.db.photos.review_rows([1])[1], [])
    assert not crop and box == BOX
    assert publication.detector.preview_animals.call_args.args[1] == .65
    assert retry.call_args.args[1] == .65


def test_second_look_propagates_cancellation_and_explains_failures(monkeypatch):
    run = _unprocessed(monkeypatch)
    rows = run.db.photos.review_rows([1, 2, 3])
    run.checkpoint = Mock(side_effect=InterruptedError("stop"))
    with pytest.raises(InterruptedError):
        run._sample(rows[1], [])
    publication.detector.retry_preview_animals.assert_not_called()
    run.checkpoint = Mock()
    retry = publication.detector.retry_preview_animals
    retry.side_effect = publication.ResourceWaitCancelled("stop")
    with pytest.raises(publication.ResourceWaitCancelled):
        run._sample(rows[1], [])
    assert 1 not in run.samples
    retry.side_effect = RuntimeError("model unavailable")
    assert run._sample(rows[2], []) is None
    publication.load_image.side_effect = OSError("unreadable")
    assert run._sample(rows[3], []) is None
    assert run.summary([])["unmeasured_reasons"] == {
        "Animal detection failed": 1, "Could not read or measure the original": 1,
    }


def test_distant_bird_can_compete_but_cannot_trigger_a_crop(monkeypatch):
    run = _unprocessed(monkeypatch)
    publication.detector.retry_preview_animals.return_value = [
        {"box": BOX, "confidence": .9, "views": 2, "distant": True},
    ]
    [bird] = run._candidates(_entry(1)["photos"], False)
    assert bird.box == BOX and not bird.detected


def test_publication_progress_includes_skipped_tiers_and_shared_photos(monkeypatch):
    run = _fake_run(monkeypatch, scores={1: .8, 2: .4, 3: .6})
    monkeypatch.setattr(run, "_version", lambda candidate: _render(candidate.priority))
    progress = []
    run.progress = lambda *args: progress.append(args)
    life = {"species": [_entry(1, 2, 3)], "meta": {}}
    highlights = {"buckets": [_entry(1, 2)], "unidentified": _entry(), "meta": {}}
    publication.prepare_site(run, life, highlights, {"photos_per_species": 1, "limit_per_bucket": 1, "cover_id": 1})
    assert progress[0] == (0, 0, 5, "1.jpg")
    assert progress[-1] == (2, 3, 5, "")
    assert run.checked == 2


@pytest.mark.parametrize(("id_score", "expected"), [(.82, 1), (.90, 2)])
def test_identification_alternative_requires_material_final_score_gain(monkeypatch, id_score, expected):
    run = _fake_run(monkeypatch, scores={1: .6, 2: .6})
    versions = {
        1: Version(Appearance(.84, 500, 0, 1, identification_score=.80), None, False),
        2: Version(Appearance(.79, 500, 0, 1, identification_score=id_score), None, False),
    }
    monkeypatch.setattr(run, "_version", lambda c: versions[c.pid])
    entry = _entry(1, 2)
    assert run.choose(entry)[0]["id"] == 1
    assert run.alternatives.get(1, (1, 0))[0] == expected
    entry["photos"][0]["is_highlighted"] = True
    assert run.choose(entry)[0]["id"] == 1
    assert not run.alternatives


def test_machine_highlight_competes_across_bursts_and_keeps_close_calls(monkeypatch):
    scores = {i: .80 for i in range(10)}
    scores.update({0: .48, 8: .73, 9: .25})
    entry = _entry(*scores)
    for photo in entry["photos"]:
        photo["quality_score"] = scores[photo["id"]]
    entry["photos"][0].update(is_highlighted=True, highlight_rank=1)
    entry["best_decision"] = {"kind": "highlight", "agent_selected": True}
    run = _fake_run(monkeypatch, scores=scores)
    rows = run.db.photos.review_rows
    run.db.photos.review_rows = lambda ids: {
        i: dict(row, width=8000 if i >= 8 else 3000, height=6000 if i >= 8 else 2000)
        for i, row in rows(ids).items()
    }
    # The more detailed subject is buried behind a run of higher scores.
    rendered = {0: .45, 8: .76}
    compare = Mock(side_effect=lambda c: _render(rendered.get(c.pid, .77)))
    monkeypatch.setattr(run, "_version", compare)
    assert run.choose(entry)[0]["id"] == 8
    assert compare.call_count == 6
    assert {0, 1, 8} <= {call.args[0].pid for call in compare.call_args_list}

    # Score and native focus by themselves cannot displace a comparable pose.
    rendered[0] = .74
    assert run.choose(entry)[0]["id"] == 0
    assert run.choose(entry, cover=9)[0]["id"] == 9
    rendered[0] = .45
    entry["best_decision"].pop("agent_selected")
    assert run.choose(entry)[0]["id"] == 0


@pytest.mark.parametrize("challenger", [.5, .50005])
def test_machine_highlight_settles_its_own_tie_only(monkeypatch, challenger):
    scores = {1: .5, 2: challenger, 3: challenger}
    run = _fake_run(monkeypatch, scores=scores)
    entry = _entry(*scores)
    for photo in entry["photos"]:
        photo["quality_score"] = scores[photo["id"]]
    entry["photos"][0].update(is_highlighted=True, highlight_rank=1)
    entry["best_decision"] = {"kind": "highlight", "agent_selected": True}
    monkeypatch.setattr(run, "_version", lambda c: _render(c.priority))

    assert run.choose(entry) == entry["photos"][:1]
    assert not run.tied and not run.review
    # The remaining slot is disputed, but the retained first photo is safe.
    assert run.choose(entry, limit=2) == entry["photos"][:1]
    assert run.tied

    # Two equally strong replacements still require review.
    scores[2] = scores[3] = .9
    assert not run.choose(entry)
    assert run.tied


def test_agent_highlight_does_not_hide_an_unprocessed_collection(monkeypatch):
    run = _fake_run(monkeypatch)
    entry = _entry(1, 2)
    entry["photos"][0].update(is_highlighted=True, highlight_rank=1)
    entry["best_decision"] = {"kind": "highlight", "agent_selected": True}
    monkeypatch.setattr(publication, "_probe", lambda row, *args, **kwargs: (row["id"] / 2, BOX, False))
    monkeypatch.setattr(run, "_version", lambda c: _render(c.priority))
    assert run.choose(entry)[0]["id"] == 2


def test_machine_pick_requires_evidence_and_considers_the_next_challenger():
    leader = Candidate({"id": 1, "highlight_rank": 1, "flag": "flagged"}, .5, BOX, score=.5, appearance_score=.5)
    hidden = Candidate({"id": 2}, .9, BOX, score=.9, appearance_score=.9)
    clear = Candidate({"id": 3, "eye_reliable": True}, .8, BOX, score=.8, appearance_score=.8)
    ranked = [hidden, clear, leader]
    publication._prefer_highlight(ranked)
    assert ranked == [clear, leader, hidden]
    leader.photo["edit_recipe"] = {"crop": BOX}
    publication._prefer_highlight(ranked)
    assert ranked[0] is leader


@pytest.mark.parametrize("pixels,reasons", [(340, []), (850, ["low subject detail"])])
def test_warn_about_weak_winner_without_dropping_the_species(monkeypatch, pixels, reasons):
    run = _fake_run(monkeypatch, scores={1: .5})
    rows = run.db.photos.review_rows([1])
    rows[1]["subject_detail_px"] = pixels
    monkeypatch.setattr(run.db.photos, "review_rows", lambda ids: rows)
    monkeypatch.setattr(run, "_version", lambda c: _render(.7))
    entry = _entry(1)
    entry["photos"][0]["reasons"] = reasons
    assert run.choose(entry) == entry["photos"]
    assert len(run.review) == 1 and "1.jpg" in run.review[0]


def test_missing_native_focus_does_not_beat_a_clearer_subject_by_skipping_the_check(monkeypatch):
    run = _fake_run(monkeypatch, scores={1: .78, 2: .76})
    monkeypatch.setattr(run, "_version", lambda c: _render(c.priority))
    monkeypatch.setattr(run, "_focus", lambda c, taxon: .65 if c.pid == 2 else None)
    assert run.choose(_entry(1, 2))[0]["id"] == 2
    monkeypatch.setattr(run, "_focus", lambda c, taxon: 0. if c.pid == 2 else None)
    assert run.choose(_entry(1, 2))[0]["id"] == 1


def test_hornero_detail_advantage_cannot_undo_the_reviewed_pose(monkeypatch):
    run = _fake_run(monkeypatch, scores={1: .8198, 2: .8299})
    entry = _entry(1, 2)
    entry.update(best_decision={"agent_selected": True}, taxonomic_class={"name": "Aves"})
    entry["photos"][0].update(flag="flagged", is_highlighted=True, highlight_rank=1, eye_reliable=True)
    # The tucked head has more feather texture at native resolution.
    monkeypatch.setattr(run, "_focus", lambda c, taxon: .2832 if c.pid == 1 else .6256)
    monkeypatch.setattr(run, "_version", lambda c: _render(.781 if c.pid == 1 else .768))
    assert run.choose(entry) == entry["photos"][:1]
    assert not run.alternatives


def test_identification_respects_highlight_even_when_both_eyes_are_reliable(monkeypatch):
    run = _fake_run(monkeypatch, scores={1: .8, 2: .8})
    entry = _entry(1, 2)
    entry["best_decision"] = {"agent_selected": True}
    entry["photos"][0].update(is_highlighted=True, highlight_rank=1, eye_reliable=True)
    entry["photos"][1].update(eye_reliable=True)
    monkeypatch.setattr(run, "_version", lambda c: _render(.75 if c.pid == 1 else .83))
    assert run.choose(entry) == entry["photos"][:1]
    assert not run.alternatives


@pytest.mark.parametrize("missing", ["box", "whole", "eye", "bill"])
def test_weaker_evidence_does_not_hide_a_good_identification_alternative(missing):
    def bird(pid, score):
        return Candidate({"id": pid}, .7, BOX, identification_score=score, pose=Pose.CLEAR_HEAD)

    primary, weak, clear = bird(1, .6), bird(2, .9), bird(3, .8)
    if missing in ("box", "whole"):
        weak.box = None if missing == "box" else FULL
    else:
        weak.pose = Pose.UNKNOWN if missing == "eye" else Pose.EYE
    assert publication._identification_pick([primary, weak, clear], False) is clear


def test_bananaquit_missing_detection_does_not_earn_maximum_subject_size():
    import numpy as np

    pixels = np.tile(np.array([55, 55, 180, 180], dtype=np.uint8), (200, 50))
    with Image.fromarray(pixels) as image:
        located = measure(image, dict(x=.25, y=.25, w=.5, h=.5))
        missing = measure(image, projected(None, None))
        assert missing.usable
        assert missing.score < located.score
        assert missing.identification_score < located.identification_score
        assert measure(image, dict(x=.01, y=.01, w=.98, h=.98)).score <= missing.score


def test_bird_landmarks_respect_head_angle_bill_visibility_and_obstructions(monkeypatch):
    import keypoints

    monkeypatch.setattr(keypoints, "weights_status", lambda _: "ready")
    eye = {"name": "left_eye", "x": 180, "y": 135, "conf": .9}
    bill = {"name": "bill", "x": 220, "y": 140, "conf": .9}
    points = [eye, bill]
    monkeypatch.setattr(keypoints, "detect_keypoints", lambda *args: points)
    with Image.new("RGB", (400, 300)) as image, Image.new("L", (200, 150), 255) as mask:
        def pose():
            return native_focus(image, BOX, "Aves", {"eye_detect_enabled": True}, mask=mask)[1]

        assert pose() == Pose.CLEAR_HEAD
        mask.paste(0, (98, 60, 103, 75))
        assert pose() == Pose.EYE
        mask.paste(255, (98, 60, 103, 75))
        bill["conf"] = .2
        assert pose() == Pose.EYE
        bill.update(x=184, y=166, conf=.9)
        assert pose() == Pose.EYE
        points.append(dict(eye, name="right_eye", x=188))
        assert pose() == Pose.CLEAR_HEAD
        mask.paste(0, (80, 60, 96, 75))
        assert pose() == Pose.UNKNOWN


def test_pose_settles_a_close_comparison_only_for_birds(monkeypatch):
    run = _fake_run(monkeypatch, scores={1: .71, 2: .7})
    entry = _entry(1, 2)
    entry["photos"][1]["eye_reliable"] = True
    monkeypatch.setattr(run, "_version", lambda c: _render(c.priority))
    assert run.choose(entry) == entry["photos"][:1]
    entry["taxonomic_class"] = {"name": "Aves"}
    assert run.choose(entry) == entry["photos"][1:]


def test_edited_oystercatcher_and_saved_edits_reach_a_full_shortlist(monkeypatch):
    scores = {i: .85 - i / 40 for i in range(12)}
    run = _fake_run(monkeypatch, scores=scores)
    entry = _entry(*scores)
    for pid, p in enumerate(entry["photos"]):
        p.update(quality_score=scores[pid], timestamp=f"2026-02-{pid+1:02}T10:00:00")
    entry["photos"][0].update(is_highlighted=True, highlight_rank=1)
    entry["best_decision"] = {"agent_selected": True}
    entry["photos"][10]["edit_recipe"] = {"crop": BOX}
    entry["photos"][11]["quality_score"] = None
    run.db.photo_versions.publication_copies = lambda ids: {11: ({"crop": BOX},)}
    render = Mock(side_effect=lambda c: _render(.99 if c.copies else .5))
    monkeypatch.setattr(run, "_version", render)
    assert run.choose(entry) == entry["photos"][11:]
    assert render.call_count == 6
    assert {0, 10, 11} <= {call.args[0].pid for call in render.call_args_list}
    assert run.choose(entry, cover=11) == entry["photos"][11:]
    assert not render.call_args.args[0].copies
