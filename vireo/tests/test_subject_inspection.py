from types import SimpleNamespace

import numpy as np
from services.subject_inspection import add_checks, reflection_candidate


def test_reflection_requires_inversion_texture_and_another_box():
    frame = dict(evidence_owner={"detection_id": 1}, regions=[
        dict(id=1, x=.4, y=.6, w=.2, h=.2), dict(id=2, x=.35, y=.15, w=.3, h=.3)])
    pixels = np.zeros((100, 100), dtype=np.uint8)
    assert reflection_candidate(pixels, frame) is None
    tile = np.random.default_rng(2).integers(0, 255, (20, 20))
    pixels[60:80, 40:60] = tile
    pixels[20:40, 40:60] = tile
    assert reflection_candidate(pixels, frame) is None
    pixels[20:40, 40:60] = tile[::-1]
    assert reflection_candidate(pixels, frame) == 2
    frame["regions"].pop()
    assert reflection_candidate(pixels, frame) is None


def test_context_can_explain_a_singleton_without_extending_the_selection():
    def rows(ids):
        return {i: {"timestamp": f"2026-01-01T12:00:00.{i}00"} for i in ids}

    db = SimpleNamespace(photos=SimpleNamespace(review_rows=rows))
    groups = [dict(number=i, encounter="same", grouped=True, partial=False, photo_ids=[i], offline_ids=[])
              for i in (1, 2, 3)]
    boxes = {i: [dict(id=i, x=.25, y=.25, w=.3, h=.2)] for i in (1, 2, 3)}
    boxes[2].append(dict(id=9, x=.3, y=.55, w=.1, h=.1))
    frames = [dict(id=2, regions=boxes[2], evidence_owner={"detection_id": 9},
                   selection_eligible=False, analysis={"eligible": True})]
    add_checks(db, frames, groups, groups[1], boxes)
    assert len(frames) == 1 and frames[0]["evidence_owner"]["detection_id"] == 9
    check = frames[0]["subject_check"]
    assert "comparison_excluded" in check["warnings"]
    assert check["alternatives"][0]["aligned_above"]
    for change in [dict(encounter="other"), dict(partial=True), dict(offline_ids=[1])]:
        add_checks(db, frames, [{**groups[0], **change}, *groups[1:]], groups[1], boxes)
        assert frames[0]["subject_check"]["alternatives"] == []
