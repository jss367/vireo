from copy import deepcopy

import pytest
from subject_checks import inspect_subjects
from subject_replay import evaluate


def burst():
    frames = []
    for i in range(3):
        bird = dict(id=i+10, x=.3+i*.01, y=.3, w=.2, h=.16, confidence=.6)
        frames.append(dict(id=i+1, timestamp=f"2026-01-01T12:00:00.{i}00", regions=[bird],
                           evidence_owner=dict(detection_id=bird["id"])))
    frames[1]["regions"].append(dict(id=50, x=.4, y=.6, w=.005, h=.006, confidence=.8))
    frames[1]["evidence_owner"]["detection_id"] = 50
    return frames


def test_advisory_only_and_replay():
    frames = burst()
    original = deepcopy(frames)
    check = inspect_subjects(frames)[1]
    assert check["warnings"] == ["tiny_region", "stronger_continuity"]
    assert check["alternatives"][0]["detection_id"] == 11
    assert frames == original
    result = evaluate([frames], [{"photo_id": 2, "acceptable_ids": [11]}])
    assert result["recovered"] == 1 and result["unlabeled"] == 2
    assert evaluate([frames], [{"photo_id": 2, "acceptable_ids": [50]}])["regressions"] == 1


def test_missing_ambiguous_and_invalid():
    frames = burst()
    frames[1]["evidence_owner"]["detection_id"] = 11
    assert not inspect_subjects(frames)[1]["alternatives"]
    frames[1]["regions"] = []
    assert inspect_subjects(frames)[1]["warnings"] == ["owner_unavailable"]
    with pytest.raises(ValueError):
        evaluate([frames], [{"photo_id": 2, "acceptable_ids": [11]}])
    with pytest.raises(ValueError):
        evaluate([frames, frames], [])


@pytest.mark.parametrize("stamp", [None, "invalid", "2026-01-01T12:00:01", "2026-01-01T11:59:59"])
def test_no_crossing_time_gaps(stamp):
    frames = burst()
    frames[2]["timestamp"] = stamp
    assert not inspect_subjects(frames)[1]["alternatives"]


def test_full_frame_and_missing_neighbor():
    frames = burst()
    frames[1]["regions"][-1].update(x=0, y=0, w=1, h=1)
    frames[2]["regions"] = []
    check = inspect_subjects(frames)[1]
    assert check["warnings"] == ["nearly_full_frame"] and not check["alternatives"]


def test_holdout_keeps_enriched_cases_and_unresolved_frames_separate():
    from subject_holdout import report

    outings = [{"outing": "A", "encounters": [burst()]}]
    sample = {"outing": "A", "photo_id": 1, "cohort": "sample", "acceptable_ids": [10]}
    extra = dict(sample, photo_id=2, cohort="extra", acceptable_ids=[50])
    unknown = {"outing": "A", "photo_id": 3, "cohort": "sample", "excluded": "uncertain"}
    result = report(outings, [sample, extra, unknown])["A"]
    assert result["sample"]["labeled"] == 1
    assert result["sample"]["excluded"] == {"uncertain": 1}
    assert result["sample"]["regressions"] == 0
    assert result["extra"]["regressions"] == 1
    for bad in (sample, dict(extra, outing="B"), dict(extra, excluded="uncertain"), dict(extra, cohort="bad")):
        with pytest.raises(ValueError):
            report(outings, [sample, bad])
    with pytest.raises(ValueError):
        report([*outings, dict(outings[0], outing="B")], [])
