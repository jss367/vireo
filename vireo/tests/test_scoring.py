# vireo/tests/test_scoring.py
"""Tests for subject-aware quality scoring (Stage 4)."""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))


def test_precomputed_percentiles_preserve_ties_and_missing_noise_estimates():
    from scoring import _percentile_rank, _Percentiles, noise_score

    values = [7, 3, 7, 0, 5, 5, 5]
    for sample in ([], [3], values):
        indexed = _Percentiles(sample)
        for value in range(10):
            assert _percentile_rank(value, indexed) == _percentile_rank(value, sample)
    noise = [None, 0.3, None, 0.8, 0.3]
    for estimate in noise:
        assert noise_score(7, _Percentiles(values), estimate, _Percentiles(noise)) == (
            noise_score(7, values, estimate, noise)
        )


# -- subject_focus_score --


def test_focus_score_high_sharpness():
    """The sharpest photo in an encounter should score high."""
    from scoring import subject_focus_score

    enc_tenegrads = [100, 200, 300, 400, 500]
    score = subject_focus_score(500, 50, enc_tenegrads)
    assert score > 0.7


def test_focus_score_low_sharpness():
    """The least sharp photo should score low."""
    from scoring import subject_focus_score

    enc_tenegrads = [100, 200, 300, 400, 500]
    score = subject_focus_score(100, 400, enc_tenegrads)
    assert score < 0.4


def test_focus_score_sharp_subject_blurry_bg():
    """Sharp subject + blurry background should boost the score."""
    from scoring import subject_focus_score

    enc = [300, 300, 300]
    # Sharp subject (300) vs very blurry background (10)
    score_good = subject_focus_score(300, 10, enc)
    # Sharp subject (300) vs sharp background (300) — misfocus
    score_bad = subject_focus_score(300, 300, enc)
    assert score_good > score_bad


def test_focus_score_none():
    from scoring import subject_focus_score

    assert subject_focus_score(None, 50, [100, 200]) == 0.0
    assert subject_focus_score(0, 50, [100, 200]) == 0.0


# -- exposure_score --


def test_exposure_midtone():
    """Well-exposed midtone subject should score high."""
    from scoring import exposure_score

    # ~115/255 ≈ 0.45 → minimal luminance penalty
    score = exposure_score(0.0, 0.0, 115)
    assert score > 0.9


def test_exposure_blown_highlights():
    """Heavy highlight clipping should score low."""
    from scoring import exposure_score

    score = exposure_score(0.5, 0.0, 200)
    assert score < 0.3


def test_exposure_deep_shadows():
    """Heavy shadow clipping penalized less than highlights."""
    from scoring import exposure_score

    score_shadow = exposure_score(0.0, 0.5, 10)
    score_highlight = exposure_score(0.5, 0.0, 240)
    # Highlights penalized harder (-6x vs -3x)
    assert score_shadow > score_highlight


def test_exposure_none_median():
    from scoring import exposure_score

    assert exposure_score(0.0, 0.0, None) == 0.5


# -- composition_score --


def test_composition_full_interior_smooth_bg():
    """Full interior bird + smooth background = high composition."""
    from scoring import composition_score

    score = composition_score(1.0, 0.0, [0.0, 100.0, 200.0])
    assert score > 0.9


def test_composition_clipped_busy_bg():
    """Clipped bird + busy background = low composition."""
    from scoring import composition_score

    score = composition_score(0.3, 200.0, [0.0, 100.0, 200.0])
    assert score < 0.3


# -- area_score --


def test_area_score_large_subject():
    from scoring import area_score

    score = area_score(0.25)  # 25% of frame
    assert score > 0.8


def test_area_score_small_subject():
    from scoring import area_score

    score = area_score(0.01)  # 1% of frame
    assert score < 0.3


def test_area_score_none():
    from scoring import area_score

    assert area_score(None) == 0.0
    assert area_score(0) == 0.0


# -- composite_quality_score --


def test_composite_score_good_photo():
    """A well-exposed, sharp, well-composed photo should score high."""
    from scoring import composite_quality_score

    photo = {
        "mask_path": "/masks/1.png",
        "detection_box": {"x": .1, "y": .1, "w": .4, "h": .4},
        "subject_tenengrad": 500,
        "bg_tenengrad": 50,
        "subject_clip_high": 0.0,
        "subject_clip_low": 0.0,
        "subject_y_median": 115,
        "crop_complete": 1.0,
        "bg_separation": 10.0,
        "subject_size": 0.15,
    }
    encounter = [photo]
    q = composite_quality_score(photo, encounter)
    assert q > 0.5


def test_composite_score_bad_photo():
    """Blurry, clipped, overexposed photo should score low."""
    from scoring import composite_quality_score

    photo = {
        "mask_path": "/masks/1.png",
        "detection_box": {"x": .1, "y": .1, "w": .4, "h": .4},
        "subject_tenengrad": 10,
        "bg_tenengrad": 500,
        "subject_clip_high": 0.4,
        "subject_clip_low": 0.0,
        "subject_y_median": 250,
        "crop_complete": 0.3,
        "bg_separation": 500.0,
        "subject_size": 0.01,
    }
    encounter = [photo]
    q = composite_quality_score(photo, encounter)
    assert q < 0.4


def test_composite_score_range():
    """Score should always be in [0, 1]."""
    from scoring import composite_quality_score

    for _ in range(20):
        import random

        photo = {
            "mask_path": "/masks/1.png",
            "detection_box": {"x": .1, "y": .1, "w": .4, "h": .4},
            "subject_tenengrad": random.uniform(0, 1000),
            "bg_tenengrad": random.uniform(0, 1000),
            "subject_clip_high": random.uniform(0, 1),
            "subject_clip_low": random.uniform(0, 1),
            "subject_y_median": random.uniform(0, 255),
            "crop_complete": random.uniform(0, 1),
            "bg_separation": random.uniform(0, 500),
            "subject_size": random.uniform(0, 0.5),
        }
        q = composite_quality_score(photo, [photo])
        assert 0 <= q <= 1, f"Score {q} out of range"


# -- hard_reject_reasons --


def test_missing_mask_is_not_a_quality_reject():
    from scoring import hard_reject_reasons

    reasons = hard_reject_reasons({}, 0.5)
    assert reasons == []


def test_reject_crop_incomplete():
    from scoring import hard_reject_reasons

    photo = _make_base_photo(crop_complete=0.4)
    reasons = hard_reject_reasons(photo, 0.8)
    assert any("crop_incomplete" in r for r in reasons)


def test_reject_highlight_clipping():
    from scoring import hard_reject_reasons

    photo = _make_base_photo(subject_clip_high=0.5)
    reasons = hard_reject_reasons(photo, 0.8)
    assert any("highlight_clipping" in r for r in reasons)


def test_reject_low_composite():
    from scoring import hard_reject_reasons

    photo = _make_base_photo(crop_complete=0.8, exposure_score=0., area_score=0.)
    reasons = hard_reject_reasons(photo, 0.3)
    assert [r.split(" ")[0] for r in reasons] == ["weak_exposure_crop_and_size"]


def test_no_reject_good_photo():
    from scoring import hard_reject_reasons

    photo = {
        "mask_path": "/masks/1.png",
        "detection_box": {"x": .1, "y": .1, "w": .4, "h": .4},
        "crop_complete": 0.95,
        "subject_clip_high": 0.01,
    }
    reasons = hard_reject_reasons(photo, 0.8)
    assert len(reasons) == 0


# -- score_encounter --


def test_score_encounter_routes_missing_analysis_to_review():
    """Unavailable quality features cannot create an automatic reject."""
    from scoring import score_encounter

    enc = {
        "photos": [
            {  # Good photo
                "subject_tenengrad": 500,
                "bg_tenengrad": 50,
                "subject_clip_high": 0.0,
                "subject_clip_low": 0.0,
                "subject_y_median": 115,
                "crop_complete": 0.95,
                "bg_separation": 10.0,
                "subject_size": 0.1,
                "mask_path": "/masks/1.png",
            "detection_box": {"x": .1, "y": .1, "w": .4, "h": .4},
            },
            {  # Analysis unavailable: no mask
                "subject_tenengrad": None,
                "bg_tenengrad": None,
                "subject_clip_high": None,
                "subject_clip_low": None,
                "subject_y_median": None,
                "crop_complete": None,
                "bg_separation": None,
                "subject_size": None,
                "mask_path": None,
            },
        ],
    }

    score_encounter(enc)
    assert enc["photos"][0]["label"] is None  # not rejected
    assert enc["photos"][0]["quality_composite"] > 0
    assert enc["photos"][1]["label"] == "REVIEW"
    assert enc["photos"][1]["quality_composite"] is None


# ---------------------------------------------------------------------------
# Eye-focus composite replacement (Milestone 7)
# ---------------------------------------------------------------------------

def _make_base_photo(**overrides):
    """Minimal photo dict with fields score_encounter needs."""
    photo = {
        "subject_tenengrad": 500,
        "bg_tenengrad": 50,
        "subject_clip_high": 0.0,
        "subject_clip_low": 0.0,
        "subject_y_median": 115,
        "crop_complete": 0.95,
        "bg_separation": 10.0,
        "subject_size": 0.15,
        "mask_path": "/masks/1.png",
        "detection_box": {"x": .1, "y": .1, "w": .4, "h": .4},
    }
    photo.update(overrides)
    return photo


def test_focus_score_uses_eye_tenengrad_when_populated():
    """When photos carry eye_tenengrad, focus_score must rank on eye sharpness, not body.

    Two photos with opposite body/eye sharpness patterns:
      A: sharp body (50000), soft eye (5000)
      B: soft body (5000), sharp eye (50000)
    Body-based ranking would score A higher; eye-based ranking scores B higher.
    """
    from scoring import score_encounter

    a = _make_base_photo(subject_tenengrad=50000, eye_tenengrad=5000)
    b = _make_base_photo(subject_tenengrad=5000, eye_tenengrad=50000)
    enc = {"photos": [a, b]}

    score_encounter(enc, config={"eye_detect_enabled": True})

    assert b["focus_score"] > a["focus_score"], (
        f"eye-based ranking should put sharp-eye photo ahead; "
        f"got A={a['focus_score']} vs B={b['focus_score']}"
    )


def test_above_one_keypoint_score_does_not_inflate_quality():
    """Only measured eye sharpness contributes to quality after localization."""
    import copy

    from scoring import score_encounter

    original = {"photos": [
        _make_base_photo(eye_tenengrad=5000, eye_conf=0.9),
        _make_base_photo(eye_tenengrad=50000, eye_conf=0.9),
    ]}
    above_one = copy.deepcopy(original)
    above_one["photos"][0]["eye_conf"] = 1.0579406023025513
    config = {"eye_detect_enabled": True, "reject_eye_focus": 0.35}
    score_encounter(original, config=config)
    score_encounter(above_one, config=config)
    for before, after in zip(original["photos"], above_one["photos"], strict=True):
        for field in ("eye_focus_score", "focus_score", "quality_composite", "reject_reasons", "label"):
            assert before[field] == after[field]


def test_focus_score_falls_back_to_subject_tenengrad_when_eye_null():
    """Photos without an eye signal keep the pre-feature body-ranking behavior."""
    from scoring import score_encounter

    a = _make_base_photo(subject_tenengrad=50000, eye_tenengrad=None)
    b = _make_base_photo(subject_tenengrad=5000, eye_tenengrad=None)
    enc = {"photos": [a, b]}

    score_encounter(enc, config={"eye_detect_enabled": True})

    assert a["focus_score"] > b["focus_score"], (
        "without eye_tenengrad, score_encounter must rank on subject_tenengrad"
    )


def test_focus_score_mixed_eye_and_body_ranks_within_their_group():
    """Mixed encounter: eye-having photos rank against each other; body-only photos
    rank against each other. No cross-contamination that would make the
    percentiles unfair."""
    from scoring import score_encounter

    # Two eye-having photos (eye sharpness: b > a).
    a = _make_base_photo(subject_tenengrad=100, eye_tenengrad=1000)
    b = _make_base_photo(subject_tenengrad=100, eye_tenengrad=10000)
    # Two body-only photos (body sharpness: d > c).
    c = _make_base_photo(subject_tenengrad=1000, eye_tenengrad=None)
    d = _make_base_photo(subject_tenengrad=10000, eye_tenengrad=None)
    enc = {"photos": [a, b, c, d]}

    score_encounter(enc, config={"eye_detect_enabled": True})

    assert b["focus_score"] > a["focus_score"]
    assert d["focus_score"] > c["focus_score"]


def test_body_only_focus_not_diluted_by_eye_capable_peers():
    """Body-only photos must rank against body-only peers, not against a cohort
    polluted by eye-capable frames whose body_tenengrad happens to be low
    (because they won the eye lottery on a small sharp eye, not a sharp body).

    Without the split cohort fix, a body-only photo's focus_score would depend
    on unrelated eye-capable subjects' body_tenengrad values.
    """
    from scoring import score_encounter

    # Mixed encounter: two eye-capable peers with very low body_tenengrad
    # (they're eye-ranked, so body sharpness is irrelevant), plus two
    # body-only photos.
    eye_a = _make_base_photo(subject_tenengrad=50, eye_tenengrad=1000)
    eye_b = _make_base_photo(subject_tenengrad=50, eye_tenengrad=10000)
    body_lo = _make_base_photo(subject_tenengrad=5000, eye_tenengrad=None)
    body_hi = _make_base_photo(subject_tenengrad=20000, eye_tenengrad=None)
    mixed_enc = {"photos": [eye_a, eye_b, body_lo, body_hi]}
    score_encounter(mixed_enc, config={"eye_detect_enabled": True})
    mixed_body_lo = body_lo["focus_score"]
    mixed_body_hi = body_hi["focus_score"]

    # Reference: the same two body-only photos alone. Their percentile ranks
    # should match the mixed case because the split cohort excludes the
    # eye-capable peers.
    ref_lo = _make_base_photo(subject_tenengrad=5000, eye_tenengrad=None)
    ref_hi = _make_base_photo(subject_tenengrad=20000, eye_tenengrad=None)
    ref_enc = {"photos": [ref_lo, ref_hi]}
    score_encounter(ref_enc, config={"eye_detect_enabled": True})

    assert mixed_body_lo == ref_lo["focus_score"], (
        f"body-only low scorer should not be diluted by eye peers: "
        f"mixed={mixed_body_lo} ref={ref_lo['focus_score']}"
    )
    assert mixed_body_hi == ref_hi["focus_score"], (
        f"body-only high scorer should not be diluted by eye peers: "
        f"mixed={mixed_body_hi} ref={ref_hi['focus_score']}"
    )


def test_relative_eye_rank_is_not_an_absolute_reject_signal():
    """A lower eye rank does not establish absolute defocus."""
    from scoring import score_encounter

    soft_eye = _make_base_photo(
        subject_tenengrad=50000, eye_tenengrad=1000,
    )
    sharp_eye = _make_base_photo(
        subject_tenengrad=50000, eye_tenengrad=50000,
    )
    enc = {"photos": [soft_eye, sharp_eye]}

    score_encounter(
        enc,
        config={"eye_detect_enabled": True, "reject_eye_focus": 0.35},
    )

    assert soft_eye["reject_reasons"] == []
    assert not any("eye_soft" in r for r in sharp_eye.get("reject_reasons", []))


def test_reject_eye_soft_does_not_fire_when_eye_null():
    """Photos without an eye signal must not trigger eye_soft — even if body is soft."""
    from scoring import score_encounter

    photo = _make_base_photo(subject_tenengrad=1000, eye_tenengrad=None)
    enc = {"photos": [photo]}

    score_encounter(enc, config={"reject_eye_focus": 0.35})

    assert not any("eye_soft" in r for r in photo.get("reject_reasons", []))


def test_eye_detect_disabled_falls_back_to_body_focus():
    """When eye_detect_enabled=False, eye_tenengrad values stored from a prior
    run must not change scoring — focus ranks on subject_tenengrad as if the
    eye columns were absent.
    """
    from scoring import score_encounter

    # Same pattern as test_focus_score_uses_eye_tenengrad_when_populated but
    # with the toggle off: the body-ranking result should win.
    a = _make_base_photo(subject_tenengrad=50000, eye_tenengrad=5000)
    b = _make_base_photo(subject_tenengrad=5000, eye_tenengrad=50000)
    enc = {"photos": [a, b]}

    score_encounter(enc, config={"eye_detect_enabled": False})

    assert a["focus_score"] > b["focus_score"]
    assert "eye_focus_score" not in a
    assert "eye_focus_score" not in b


def test_eye_detect_missing_config_defaults_disabled():
    """Missing eye_detect_enabled follows the global default: disabled."""
    from scoring import score_encounter

    a = _make_base_photo(subject_tenengrad=50000, eye_tenengrad=5000)
    b = _make_base_photo(subject_tenengrad=5000, eye_tenengrad=50000)
    enc = {"photos": [a, b]}

    score_encounter(enc)

    assert a["focus_score"] > b["focus_score"]
    assert "eye_focus_score" not in a
    assert "eye_focus_score" not in b


def test_eye_detect_disabled_suppresses_eye_soft_reject():
    """Toggling eye detection off must also stop eye_soft from firing on
    photos that already have eye_tenengrad from prior runs.
    """
    from scoring import score_encounter

    soft_eye = _make_base_photo(
        subject_tenengrad=50000, eye_tenengrad=1000,
    )
    enc = {"photos": [soft_eye]}

    score_encounter(
        enc,
        config={"eye_detect_enabled": False, "reject_eye_focus": 0.35},
    )

    assert not any(
        "eye_soft" in r for r in soft_eye.get("reject_reasons", [])
    )


def test_score_encounter_honors_nested_pipeline_eye_detect_enabled():
    """When callers pass a full effective config (with pipeline keys nested
    under ``config['pipeline']``), score_encounter must honor the nested
    ``eye_detect_enabled`` rather than silently reading it as absent.

    ``build_best_batch_response`` and the browse-selection batch review
    path both hand ``run_selected_batch_review`` the top-level effective
    config. Without this normalization, photos with a real ``eye_tenengrad``
    would rank by body sharpness in those flows even in workspaces where
    Settings has eye detection enabled.
    """
    from scoring import score_encounter

    a = _make_base_photo(subject_tenengrad=50000, eye_tenengrad=5000)
    b = _make_base_photo(subject_tenengrad=5000, eye_tenengrad=50000)
    enc = {"photos": [a, b]}

    # Nested shape, matching effective_cfg = db.get_effective_config(...)
    score_encounter(enc, config={"pipeline": {"eye_detect_enabled": True}})

    assert b["focus_score"] > a["focus_score"], (
        f"nested pipeline eye_detect_enabled must reach scoring; got "
        f"A={a['focus_score']} vs B={b['focus_score']}"
    )


def test_score_encounter_nested_pipeline_disables_eye_when_false():
    """Symmetric to the nested-enabled test: a nested
    ``pipeline.eye_detect_enabled=False`` must suppress eye-based ranking
    even when top-level config keys are also present.
    """
    from scoring import score_encounter

    a = _make_base_photo(subject_tenengrad=50000, eye_tenengrad=5000)
    b = _make_base_photo(subject_tenengrad=5000, eye_tenengrad=50000)
    enc = {"photos": [a, b]}

    score_encounter(enc, config={"pipeline": {"eye_detect_enabled": False}})

    assert a["focus_score"] > b["focus_score"]
    assert "eye_focus_score" not in a
    assert "eye_focus_score" not in b


def test_legacy_nested_focus_threshold_cannot_reject_by_percentile():
    """Legacy saved thresholds remain compatible but cannot reject by rank."""
    from scoring import score_encounter

    soft_eye = _make_base_photo(
        subject_tenengrad=50000, eye_tenengrad=1000,
    )
    enc = {"photos": [soft_eye]}

    score_encounter(
        enc,
        config={"pipeline": {
            "eye_detect_enabled": True,
            "reject_eye_focus": 0.75,
        }},
    )

    assert soft_eye["eye_focus_score"] == 0.5
    assert soft_eye["reject_reasons"] == []


def test_cached_selected_masks_follow_file_mask_focus_rejection_policy():
    """Cache-backed subject and eye evidence must obey the same rejection gates."""
    from scoring import score_encounter
    for eye_enabled in (False, True):
        baseline = [
            _make_base_photo(subject_tenengrad=1000, bg_tenengrad=50000, eye_tenengrad=1000 if eye_enabled else None),
            _make_base_photo(subject_tenengrad=50000, eye_tenengrad=50000 if eye_enabled else None),
        ]
        cached = [{**photo, "mask_path": None, "subject_mask_available": True} for photo in baseline]
        config = {"eye_detect_enabled": eye_enabled}
        score_encounter({"photos": baseline}, config=config)
        score_encounter({"photos": cached}, config=config)
        assert cached[0]["label"] != "REJECT"
        assert not any(r.startswith(("out_of_focus", "eye_soft")) for r in cached[0]["reject_reasons"])
        for actual, expected in zip(cached, baseline, strict=True):
            assert actual["reject_reasons"] == expected["reject_reasons"]
            assert actual["focus_score"] == expected["focus_score"]
            assert actual["label"] == expected["label"]


def test_score_encounter_attaches_the_cross_encounter_quality_when_detail_is_measured():
    """Beside the encounter rank, each scored photo carries comparable_quality
    (None until its subject detail is measured); review photos carry None."""
    from scoring import comparable_quality, score_encounter

    measured = _make_base_photo(id=1, subject_detail=16000.0, subject_detail_px=900.0)
    unmeasured = _make_base_photo(id=2)
    unready = _make_base_photo(id=3, subject_detail=16000.0, mask_path=None)
    encounter = score_encounter({"photos": [measured, unmeasured, unready]})
    by_id = {p["id"]: p for p in encounter["photos"]}
    assert by_id[1]["comparable_quality"] == comparable_quality(measured)
    assert by_id[1]["comparable_quality"]["detail"] == 16000.0
    assert by_id[2]["comparable_quality"] is None
    assert by_id[3]["comparable_quality"] is None and by_id[3]["label"] == "REVIEW"
