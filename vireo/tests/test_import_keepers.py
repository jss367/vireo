"""The relative order is advisory even for an apparently excellent subject."""

import pytest
from keeper_replay import evaluate
from services.import_keepers import propose_keepers, rank


def frame(pid, detail=50, shape="fff"):
    values = dict(subject_detail=detail, subject_tenengrad=35, bg_tenengrad=15, eye_conf=.92,
                  eye_x=.5, eye_y=.5, eye_status="measured", eye_measurement_box=[.48, .48, .04, .04],
                  eye_tenengrad=60, subject_y_median=125, subject_clip_high=0., subject_clip_low=0.,
                  subject_size=.09, crop_complete=1.)
    visual = dict(generation="current", values=values, mask_shape=shape,
                  scale=dict(width=1024, height=800, source="original"))
    region = dict(id=pid*2, x=.3, y=.3, w=.4, h=.4, visual=visual)
    return dict(id=pid, width=6000, height=4500, regions=[region], evidence_owner={"detection_id": pid*2},
                pending=True, flag="none", rating=0, subject_detail=detail, selection_eligible=True)


def test_complementary_silhouette_and_eye_are_explained():
    frames = [frame(1), frame(2, 49), frame(3, 48, "f00")]
    result = propose_keepers(frames, {"ranked_candidate_id": 1})
    first, different, last = result["alternatives"]
    assert (first["photo_id"], different["photo_id"], last["photo_id"]) == (1, 3, 2)
    assert different["difference"] > last["difference"]
    assert first["basis"] == "subject_and_eye"
    assert "detection_id=2&analysis_key=current" in first["eye"]["focus_url"]
    assert first["eye"]["native_window_px"] == 180
    assert all(not g["assessment"]["eligible"] for g in result["gates"])
    assert not result["pick_ids"] and not result["reject_ids"]


@pytest.mark.parametrize("change", [{"eye_conf": .2}, {"eye_x": .8}, {"eye_status": "not_located"},
                                    {"eye_measurement_box": [.499, .499, .002, .002]}, {"bg_tenengrad": 75}])
def test_weak_eye_reverts_to_subject(change):
    f = frame(1)
    f["regions"][0]["visual"]["values"].update(change)
    assert rank([f])[0]["basis"] == "subject_detail"


def test_current_analysis_cannot_reset_neighbor_exclusions_or_explicit_clears():
    fragment = dict(frame(1, 1000), selection_eligible=False, analysis_reasons=["small_mask"])
    displaced = dict(frame(2, 999), selection_eligible=False, analysis_reasons=["displaced"])
    cleared = dict(frame(3, 995), flag_confirmation_status="confirmed")
    result = propose_keepers([fragment, displaced, cleared, frame(4)], {"ranked_candidate_id": 4})
    assert [item["photo_id"] for item in result["alternatives"]] == [4]
    assert result["protected_ids"] == [1, 2, 3]


def test_unmatched_lapsed_or_protected_evidence():
    frames = [frame(i) for i in range(1, 8)]
    frames[0]["evidence_owner"]["detection_id"] = 100
    frames[1]["regions"][0]["visual"]["generation"] = None
    frames[2]["regions"] *= 2
    frames[3]["rating"] = 2
    frames[4]["flag"] = "rejected"
    frames[5]["pending"] = False
    frames[6]["regions"][0]["visual"]["values"]["subject_clip_low"] = .8
    result = propose_keepers(frames, {"ranked_candidate_id": None})
    assert result["unranked_ids"] == result["protected_ids"] == list(range(1, 7))
    assert result["concerns"][0]["photo_id"] == 7
    assert not result["reject_ids"]


def test_replay_keeps_encounters_together_and_counts_no_pick_bursts():
    groups = [dict(encounter="a", frames=[frame(1), frame(2, 40)], preferred=[2]),
              dict(encounter="a", frames=[frame(3), frame(4, 40)], preferred=[4]),
              dict(encounter="b", frames=[frame(5)], preferred=[])]
    result = evaluate(groups)
    assert result["singletons"] == 1 and result["preferred_groups"] == 2
    for stats in result["methods"].values():
        assert stats["1"]["inspected"] == 3
        assert stats["3"]["inspected"] == 5 and stats["3"]["recovered"] == 2
    assert result["methods"]["trained"]["1"]["recovered"] == 0
    groups[0]["frames"][0].update(flag="flagged", rating=5)
    assert evaluate(groups) == result
    groups[0]["encounter"] = "different"
    assert evaluate(groups)["methods"]["trained"]["1"]["recovered"] == 2
    with pytest.raises(ValueError):
        evaluate(groups * 2)


def test_eye_outside_mask_cannot_support_a_keeper():
    f = frame(1)
    f["regions"][0]["visual"]["eye_on_mask"] = False
    result = propose_keepers([f], {"ranked_candidate_id": 1})
    assert result["alternatives"][0]["basis"] == "subject_detail"
    assert result["alternatives"][0]["eye"] is None
    assert "mask" in result["concerns"][0]["reason"]
