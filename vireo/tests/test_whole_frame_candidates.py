"""Classify smaller regions without discarding a retained whole-frame target."""

import pytest
from classify_job.run_helpers import _CachePeek
from faint_regions import INAT21_ID
from test_candidate_checker import BIOCLIP, BIOCLIP_2, TIMM, _plan_scene, _timm_job
from test_candidate_checker import crops as prepared_crops
from test_candidate_checker import installed as installed_models
from test_candidate_subjects import _clf, _detect, _job_run, _photo, _region, _spec_pass, _stage_pass
from test_candidate_subjects import db as catalog
from test_faint_regions import _classifier

db = catalog
installed = installed_models
crops = prepared_crops
FRAME = dict(x=0., y=0., w=.95, h=.99)
SMALL = dict(x=.35, y=.35, w=.2, h=.2)


def _pending(db, pid, floor=.2):
    return [r["id"] for r in db.candidate_subjects.pending([pid], floor, "BioCLIP", "fp1")]


def test_only_a_retained_whole_animal_suppresses_frame_sized_candidates(db):
    photo = _photo(db, "frame.jpg")
    pid = photo["id"]
    frame, _, person, faint = _detect(db, photo, [
        _region("animal", .4, FRAME), _region("vehicle", .84, dict(x=0., y=0., w=1., h=1.)),
        _region("person", .27), _region("animal", .15, SMALL),
    ])
    repo = db.candidate_subjects
    assert repo.whole_frame_photo_ids([pid], .2) == {pid}
    assert _pending(db, pid) == [person]
    assert [r["id"] for r in repo.faint_regions([pid], .2)] == [faint]
    assert not _pending(db, pid, .3)
    assert not repo.faint_regions([pid], .15)
    assert not repo.whole_frame_photo_ids([pid], .5)
    assert not repo.faint_regions([pid], .5)  # strongest remaining box is above the band
    db.conn.execute("UPDATE detections SET subject_verdict='not_animal' WHERE id IN (?,?)", (person, faint))
    assert not _pending(db, pid)
    assert not repo.faint_regions([pid], .2)
    db.conn.execute("UPDATE detections SET subject_verdict='not_animal' WHERE id=?", (frame,))
    assert not repo.whole_frame_photo_ids([pid], .2)
    assert _pending(db, pid)


def test_smaller_animal_blocks_faint_and_requires_strictly_better_focus(db):
    photo = _photo(db, "two.jpg")
    pid = photo["id"]
    _, animal, person, _ = _detect(db, photo, [
        _region("animal", .88, FRAME), _region("animal", .5),
        _region("person", .4, SMALL), _region("animal", .14, dict(x=.6, y=.6, w=.3, h=.3)),
    ])
    assert not db.candidate_subjects.faint_regions([pid], .2)
    assert not _pending(db, pid)
    db.conn.executemany("INSERT INTO subject_focus VALUES (?, 3, 0, 0)", [(animal,), (person,)])
    assert not _pending(db, pid)
    db.conn.execute("UPDATE subject_focus SET af=4 WHERE detection_id=?", (person,))
    assert _pending(db, pid) == [person]


@pytest.mark.parametrize("kind", ["selected", "borrowed", "unavailable"])
def test_cached_animal_does_not_answer_person_check(db, tmp_path, installed, crops, monkeypatch, kind):
    photo = _photo(db, "cached.jpg")
    pid = photo["id"]
    frame, person = _detect(db, photo, [_region("animal", .88, FRAME), _region("person", .7, SMALL)])
    clf = _clf({pid: (.37, .26)})
    if kind == "selected":
        model = BIOCLIP
        run = _job_run(db, [photo], set(), clf, tmp_path)
    else:
        model = TIMM
        installed(*([TIMM, BIOCLIP_2] if kind == "borrowed" else [TIMM]))
        run = _timm_job(db, [photo], tmp_path, clf, [])
        run.detect_handoff.non_animal_ids.clear()
    run.detection_map[pid] = [dict(db.detections.row(frame))]
    peek = _CachePeek(peek_model=model, desired_classifier_model=model["name"],
                      desired_labels_fingerprint="fp1", detector_confidence=.2)
    monkeypatch.setattr("classify_job.job_run._all_photos_cache_satisfied", lambda *a, **k: True)
    assert run.cache_satisfied(peek) == (kind == "unavailable")
    if kind == "unavailable":
        return
    run.keep_recognized_candidates()
    assert not db.candidate_subjects.evidence([person])[person]["promoted"]
    assert [r["id"] for r in run.detection_map[pid]] == [frame]
    assert run.cache_satisfied(peek)
    assert db.detections.subject_group_counts([pid], .2)["with_animal"] == 1


@pytest.mark.parametrize("faint", [True, False])
@pytest.mark.parametrize("pipeline", [True, False])
def test_filtered_cache_gains_one_target_and_keeps_the_original(db, tmp_path, installed, crops, pipeline, faint):
    photo = _photo(db, "cached.jpg")
    pid = photo["id"]
    boxes = [_region("animal", .72, FRAME), _region("animal", .16, SMALL)]
    if not faint:
        boxes.append(_region("vehicle", .6))
    ids = _detect(db, photo, boxes)
    filtered = {pid: [dict(db.detections.row(ids[0]))]}
    clf = _clf({pid: (.55, .20)})
    if pipeline:
        spec = _spec_pass(0, INAT21_ID, _classifier(), "timm") if faint else _spec_pass(0, "BioCLIP", clf)
        run = _stage_pass(db, [photo], [spec.spec])
        run.pipeline_cfg = {}
        run.cached_detections = filtered
        for _ in range(2):
            run._keep_recognized_candidates(spec)
    else:
        installed(TIMM, BIOCLIP_2)
        run = _timm_job(db, [photo], tmp_path, clf, [])
        run.detect_handoff.non_animal_ids.clear()
        run.detection_map = filtered
        run.clf.classify.return_value = _classifier().classify.return_value
        for _ in range(2):
            run.keep_recognized_candidates()
    assert [r["id"] for r in filtered[pid]] == [ids[0], ids[-1]]
    assert not db.candidate_subjects.faint_regions([pid], .2)
    assert set(db.candidate_subjects.evidence(ids)) == {ids[-1]}


def test_plan_counts_both_checks_without_claiming_the_photo_has_no_subject(tmp_path, monkeypatch):
    import models
    from pipeline_plan import compute_plan
    from test_pipeline_plan import _params

    db, pid = _plan_scene(tmp_path, monkeypatch, stand_in_installed=True)
    specs = models.get_models()
    specs[0]["id"] = INAT21_ID
    db.detections.save(pid, [_region("animal", .6, FRAME), _region("person", .55),
                             _region("animal", .14, SMALL)], detector_model="megadetector-v6")
    db.commit()
    result = compute_plan(db, _params(model_ids=[INAT21_ID]), str(tmp_path / "test.db"))["stages"]["Classify"]
    assert result["detail"]["candidate_check"]["photos"] == 1
    assert result["detail"]["faint_regions"] == 1
    assert result["detail"]["without_subject"] == 0
    assert "of them" not in result["summary"]
    db.close()
