"""End-to-end render tests for local (mask-weighted) adjustments.

Synthetic masks through apply_recipe_to_loaded_image: weighted tone,
geometry-transformed weights, feathering, two-branch local detail, and the
all-or-nothing disable when the mask is unusable.
"""

import os
import sys

import numpy as np
from PIL import Image, ImageFilter

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

import image_edits
from image_edits import apply_recipe_to_loaded_image

MASK_REF = "a1b2c3d4e5f6"


def _left_half_mask(width=80, height=60):
    arr = np.zeros((height, width), dtype=np.uint8)
    arr[:, : width // 2] = 255
    return Image.fromarray(arr, "L")


def _gray(width=80, height=60, level=100):
    return Image.new("RGB", (width, height), (level, level, level))


def _local(regions, feather=None):
    mask = {"ref": MASK_REF, "source_digest": "d"}
    if feather is not None:
        mask["feather"] = feather
    return {"mask": mask, "regions": regions}


def _luma(img):
    arr = np.asarray(img).astype(np.float32)
    return 0.2126 * arr[..., 0] + 0.7152 * arr[..., 1] + 0.0722 * arr[..., 2]


def test_subject_exposure_brightens_only_masked_half():
    img = _gray()
    recipe = {
        "local": _local(
            [{"region": "subject", "adjustments": {"exposure": 1.5}}]
        )
    }

    out = apply_recipe_to_loaded_image(
        img, recipe, native_size=(80, 60), local_mask=_left_half_mask()
    )

    y = _luma(out)
    base = _luma(img)
    assert np.mean(y[:, :35]) > np.mean(base[:, :35]) + 30
    # Unmasked side stays put (small tolerance for float round-trip).
    assert np.max(np.abs(y[:, 45:] - base[:, 45:])) <= 1.0


def test_background_region_uses_inverse_weight():
    img = _gray(level=150)
    recipe = {
        "local": _local(
            [{"region": "background", "adjustments": {"exposure": -2.0}}]
        )
    }

    out = apply_recipe_to_loaded_image(
        img, recipe, native_size=(80, 60), local_mask=_left_half_mask()
    )

    y = _luma(out)
    assert np.mean(y[:, :35]) > 140          # subject half untouched
    assert np.mean(y[:, 45:]) < 90           # background half darkened


def test_weight_follows_recipe_geometry():
    # Flip horizontal: the brightened half must flip with the image.
    img = _gray()
    recipe = {
        "flip": {"horizontal": True},
        "local": _local(
            [{"region": "subject", "adjustments": {"exposure": 1.5}}]
        ),
    }

    out = apply_recipe_to_loaded_image(
        img, recipe, native_size=(80, 60), local_mask=_left_half_mask()
    )

    y = _luma(out)
    assert np.mean(y[:, 45:]) > np.mean(y[:, :35]) + 30


def test_weight_respects_crop():
    # Cropping to the masked half yields a fully brightened result.
    img = _gray()
    recipe = {
        "crop": {"x": 0.0, "y": 0.0, "w": 0.5, "h": 1.0},
        "local": _local(
            [{"region": "subject", "adjustments": {"exposure": 1.5}}]
        ),
    }

    out = apply_recipe_to_loaded_image(
        img, recipe, native_size=(80, 60), local_mask=_left_half_mask()
    )

    y = _luma(out)
    base = _luma(img)
    assert np.min(y) > np.mean(base) + 25


def test_missing_mask_disables_all_local_regions():
    img = _gray()
    recipe = {
        "adjustments": {"contrast": 20},
        "local": _local(
            [
                {"region": "subject", "adjustments": {"exposure": 2.0}},
                {"region": "background", "adjustments": {"exposure": -2.0}},
            ]
        ),
    }

    with_local_but_no_mask = apply_recipe_to_loaded_image(
        img, recipe, native_size=(80, 60), local_mask=None
    )
    global_only = apply_recipe_to_loaded_image(
        img, {"adjustments": {"contrast": 20}}, native_size=(80, 60)
    )

    assert np.array_equal(
        np.asarray(with_local_but_no_mask), np.asarray(global_only)
    )


def test_aspect_mismatched_mask_disables_local():
    img = _gray()
    recipe = {
        "local": _local(
            [{"region": "subject", "adjustments": {"exposure": 2.0}}]
        )
    }
    square_mask = _left_half_mask(width=60, height=60)  # 1:1 vs 4:3 photo

    out = apply_recipe_to_loaded_image(
        img, recipe, native_size=(80, 60), local_mask=square_mask
    )

    assert np.array_equal(np.asarray(out), np.asarray(img))


def test_feather_softens_the_transition():
    img = _gray()
    hard_recipe = {
        "local": _local(
            [{"region": "subject", "adjustments": {"exposure": 2.0}}]
        )
    }
    soft_recipe = {
        "local": _local(
            [{"region": "subject", "adjustments": {"exposure": 2.0}}],
            feather=8.0,
        )
    }

    hard = _luma(apply_recipe_to_loaded_image(
        img, hard_recipe, native_size=(80, 60), local_mask=_left_half_mask()
    ))
    soft = _luma(apply_recipe_to_loaded_image(
        img, soft_recipe, native_size=(80, 60), local_mask=_left_half_mask()
    ))

    # Max adjacent-column jump across the seam is smaller when feathered.
    hard_step = np.max(np.abs(np.diff(np.mean(hard, axis=0))))
    soft_step = np.max(np.abs(np.diff(np.mean(soft, axis=0))))
    assert soft_step < hard_step * 0.6


def test_local_tone_feather_uses_detail_scale_override():
    # The edit-preview endpoint strips crop from the recipe and passes
    # detail_scale computed from the crop-inclusive recipe. The local tone
    # feather must honour that override so the preview's mask falloff matches
    # what the saved (cropped) render will produce; otherwise the tone pass
    # uses the crop-stripped scale while the detail pass uses the saved-render
    # scale and preview/export disagree for cropped feathered local edits.
    img = _gray()
    recipe = {
        "local": _local(
            [{"region": "subject", "adjustments": {"exposure": 2.0}}],
            feather=8.0,
        )
    }

    def seam_step(detail_scale):
        out = apply_recipe_to_loaded_image(
            img, recipe, native_size=(80, 60), local_mask=_left_half_mask(),
            detail_scale=detail_scale,
        )
        y = _luma(out)
        return float(np.max(np.abs(np.diff(np.mean(y, axis=0)))))

    default = seam_step(None)          # scale=1.0 from the uncropped recipe
    small_scale = seam_step(0.25)      # simulates a 4x tighter saved render
    # Smaller scale → narrower feather → harder transition (larger step).
    assert small_scale > default * 1.5


def test_local_detail_two_branch_blend():
    # Soft edges in both halves; subject-only sharpen must raise acutance on
    # the masked half and leave the other half at the global (unsharpened)
    # rendering.
    arr = np.zeros((60, 80, 3), dtype=np.uint8)
    arr[:, 12:20, :] = 200   # edge inside subject half
    arr[:, 52:60, :] = 200   # edge inside background half
    img = Image.fromarray(arr, "RGB").filter(ImageFilter.GaussianBlur(1.2))

    recipe = {
        "local": _local(
            [{"region": "subject", "adjustments": {"sharpen": 90}}]
        )
    }

    out = apply_recipe_to_loaded_image(
        img, recipe, native_size=(80, 60), local_mask=_left_half_mask()
    )

    base = _luma(img)
    y = _luma(out)

    def max_step(y2d, lo, hi):
        return float(np.max(np.abs(np.diff(y2d[:, lo:hi], axis=1))))

    assert max_step(y, 6, 26) > max_step(base, 6, 26) * 1.15
    assert abs(max_step(y, 46, 66) - max_step(base, 46, 66)) < 2.0


def test_local_detail_composes_with_global_detail():
    # Global sharpen everywhere + extra subject NR: background half must keep
    # the global sharpening (not lose it because a local branch ran).
    arr = np.zeros((60, 80, 3), dtype=np.uint8)
    arr[:, 52:60, :] = 200
    img = Image.fromarray(arr, "RGB").filter(ImageFilter.GaussianBlur(1.2))

    recipe = {
        "adjustments": {"sharpen": 70},
        "local": _local(
            [{"region": "subject", "adjustments": {"noise_reduction": 60}}]
        ),
    }
    global_only = {"adjustments": {"sharpen": 70}}

    out = _luma(apply_recipe_to_loaded_image(
        img, recipe, native_size=(80, 60), local_mask=_left_half_mask()
    ))
    ref = _luma(apply_recipe_to_loaded_image(
        img, global_only, native_size=(80, 60)
    ))

    # Background half matches the global-sharpen render closely.
    assert np.max(np.abs(out[:, 46:] - ref[:, 46:])) <= 2.0


def test_weighted_tone_tiling_matches_single_pass(monkeypatch):
    rng = np.random.default_rng(21)
    src = rng.integers(0, 256, size=(90, 17, 3), dtype=np.uint8)
    img = Image.fromarray(src, "RGB")
    mask = _left_half_mask(width=17, height=90)
    recipe = {
        "adjustments": {"exposure": 0.4},
        "local": _local(
            [
                {"region": "subject", "adjustments": {"exposure": 1.0}},
                {"region": "background", "adjustments": {"saturation": -40}},
            ],
            feather=3.0,
        ),
    }

    whole = np.asarray(apply_recipe_to_loaded_image(
        img, recipe, native_size=(17, 90), local_mask=mask
    ))
    monkeypatch.setattr(image_edits, "_ADJUST_TILE_PIXELS", 17)
    tiled = np.asarray(apply_recipe_to_loaded_image(
        img, recipe, native_size=(17, 90), local_mask=mask
    ))

    assert np.array_equal(whole, tiled)


def test_range_combinations_isolate_selected_colors_on_either_side():
    # Reds straddle the hue boundary. Neutral feathers have no hue.
    colors = [(160, 5, 10), (120, 120, 120), (160, 10, 5), (5, 160, 5)]
    image = Image.fromarray(np.tile(np.array(colors, np.uint8), (4, 1, 1)))
    mask = _left_half_mask(4, 4)
    for mode, selected in [
        ("intersect", [1, 0, 0, 0]), ("subtract", [0, 1, 0, 0]), ("add", [1, 1, 1, 0]),
    ]:
        for region in ("subject", "background"):
            entry = {"name": "Red", "region": region, "hue": 0, "mode": mode,
                     "adjustments": {"exposure": -1}}
            recipe = image_edits.normalize_recipe({"local": {**_local([]), "ranges": [entry]}})
            overlay = image_edits.range_overlay_weight(image, recipe, mask, 0, 1, None)
            expected = selected if region == "subject" else selected[2:] + selected[:2]
            np.testing.assert_array_equal(overlay[0], expected)
            out = apply_recipe_to_loaded_image(image, recipe, local_mask=mask)
            np.testing.assert_array_equal((_luma(image) - _luma(out) > 5)[0], expected)
            np.testing.assert_array_equal(apply_recipe_to_loaded_image(image, recipe), image)


def test_range_softness_and_overlap_use_unedited_brightness_before_clamping():
    image = Image.fromarray(np.tile(np.array([51, 102, 153, 204], np.uint8)[None, :, None], (4, 1, 3)))
    mask = Image.new("L", image.size, 255)
    item = {"name": "Lights", "region": "subject", "low": 50, "softness": 20,
            "adjustments": {"exposure": -2}}
    recipe = image_edits.normalize_recipe({"local": {**_local([]), "ranges": [item]}})
    weight = image_edits.range_overlay_weight(image, recipe, mask, 0, 1, None)
    np.testing.assert_allclose(weight[0], [0, 0.5, 1, 1], atol=1e-5)
    ranges = recipe["local"]["ranges"]
    ranges.extend([{**ranges[0], "adjustments": {"exposure": -3}},
                   {**ranges[0], "adjustments": {"exposure": 5}}])
    recipe["adjustments"] = {"exposure": -1}
    expected = apply_recipe_to_loaded_image(image, {"adjustments": recipe["adjustments"]})
    np.testing.assert_array_equal(apply_recipe_to_loaded_image(image, recipe, local_mask=mask), expected)


def test_range_tone_with_geometry_and_tiling_preserves_alpha(monkeypatch):
    image = _gray(level=40).convert("RGBA")
    image.putalpha(130)
    mask = _left_half_mask()
    recipe = {"rotation": 90, "crop": {"x": 0, "y": 0.25, "w": 1, "h": 0.5},
              "local": {**_local([], feather=2), "ranges": [
                  {"name": "Dark", "region": "subject", "high": 45,
                   "adjustments": {"shadows": 90, "contrast": 10}},
              ]}}
    result = apply_recipe_to_loaded_image(image, recipe, local_mask=mask)
    monkeypatch.setattr(image_edits, "_ADJUST_TILE_PIXELS", 101)
    tiled = apply_recipe_to_loaded_image(image, recipe, local_mask=mask)
    np.testing.assert_array_equal(result, tiled)
    assert result.size == (60, 40)
    assert np.all(np.asarray(result)[..., 3] == 130)
    assert _luma(result)[:10].mean() > _luma(result)[-10:].mean() + 2


def test_missing_range_brush_skips_only_that_edit_and_refuses_overlay():
    import pytest
    from edit_recipe import RecipeError

    image = _gray()
    mask = _left_half_mask()
    target = {"name": "Eye", "region": "subject", "brush": {"ref": "c" * 12},
              "adjustments": {"exposure": 3}}
    other = {"name": "Grass", "region": "background", "adjustments": {"exposure": -1}}
    recipe = image_edits.normalize_recipe({"local": {**_local([]), "ranges": [target, other]}})
    expected = apply_recipe_to_loaded_image(image, {"local": {**_local([]), "ranges": [other]}}, local_mask=mask)
    for brush in (None, Image.new("L", (40, 20), 255)):
        mask.info["range_brushes"] = {"c" * 12: brush}
        np.testing.assert_array_equal(apply_recipe_to_loaded_image(image, recipe, local_mask=mask), expected)
        with pytest.raises(RecipeError, match="brush"):
            image_edits.range_overlay_weight(image, recipe, mask, 0, 1, None)
        assert image_edits.range_overlay_weight(image, recipe, mask, 1, 1, None)[30, 70] == 1


def test_painted_range_tracks_tiled_geometry_and_brightness(monkeypatch):
    image = _gray(level=160)
    image.paste((30, 30, 30), (0, 30, 80, 60))
    mask = _left_half_mask()
    brush = Image.new("L", (40, 30))
    brush.paste(128, (5, 5, 35, 25))
    mask.info["range_brushes"] = {"b" * 12: brush}
    selection = {"name": "Eye", "region": "subject", "high": 20, "softness": 0,
                 "brush": {"ref": "b" * 12}, "adjustments": {"exposure": 2}}
    recipe = image_edits.normalize_recipe({
        "rotation": 90, "flip": {"horizontal": True}, "crop": {"x": 0, "y": .1, "w": 1, "h": .8},
        "local": {**_local([]), "ranges": [selection]},
    })
    expected = apply_recipe_to_loaded_image(image, recipe, local_mask=mask)
    monkeypatch.setattr(image_edits, "_ADJUST_TILE_PIXELS", 131)
    overlay = image_edits.range_overlay_weight(image, recipe, mask, 0, 1, None)
    rendered = apply_recipe_to_loaded_image(image, recipe, local_mask=mask)
    np.testing.assert_array_equal(rendered, expected)
    assert np.isclose(overlay[10, 35], 128 / 255) and _luma(rendered)[10, 35] > 38
    assert overlay[10, 55] == overlay[10, 15] == overlay[40, 35] == 0
    assert _luma(rendered)[40, 35] == 30


def _grain(width=96, height=64):
    noise = np.random.default_rng(4).normal(128, 12, (height, width, 3))
    return Image.fromarray(noise.astype(np.uint8))


def _range(region="subject", **adjustments):
    return {"name": region, "region": region, "adjustments": adjustments}


def test_range_detail_uses_separate_masks_and_preserves_unselected_pixels():
    image = _grain()
    mask = _left_half_mask(*image.size)
    eye = _range(sharpen=85)
    eye["brush"] = {"ref": "c" * 12}
    brush = Image.new("L", image.size)
    brush.paste(255, (10, 10, 30, 30))
    mask.info["range_brushes"] = {eye["brush"]["ref"]: brush}
    grass = _range("background", noise_reduction=90)
    recipe = {"local": {**_local([]), "ranges": [eye, grass]}}
    result = np.asarray(apply_recipe_to_loaded_image(image, recipe, local_mask=mask))
    expected = np.array(image)
    sharp = np.asarray(apply_recipe_to_loaded_image(image, {"adjustments": eye["adjustments"]}))
    smooth = np.asarray(apply_recipe_to_loaded_image(image, {"adjustments": grass["adjustments"]}))
    expected[10:30, 10:30] = sharp[10:30, 10:30]
    expected[:, 48:] = smooth[:, 48:]
    assert expected[10:30, 10:30].std() > 15 and expected[:, 48:].std() < 8
    np.testing.assert_array_equal(result, expected)
    np.testing.assert_array_equal(apply_recipe_to_loaded_image(image, recipe), image)
    mask.info["range_brushes"] = {}
    unpainted = apply_recipe_to_loaded_image(image, recipe, local_mask=mask)
    np.testing.assert_array_equal(np.asarray(unpainted)[:, :48], np.asarray(image)[:, :48])
    np.testing.assert_array_equal(np.asarray(unpainted)[:, 48:], smooth[:, 48:])


def test_overlapping_detail_combines_with_global_and_region_before_clamping():
    image = _grain()
    mask = _left_half_mask(*image.size)
    regions = [{"region": "subject", "adjustments": {"sharpen": 80, "noise_reduction": -80}}]
    adjustments = {"sharpen": 60, "noise_reduction": 50, "sharpen_radius": 2}
    ranges = [_range(sharpen=-95, noise_reduction=95), _range(sharpen=15, noise_reduction=-15)]
    for order in (ranges, ranges[::-1]):
        recipe = {"adjustments": adjustments, "local": {**_local(regions), "ranges": order}}
        result = apply_recipe_to_loaded_image(image, recipe, local_mask=mask)
        expected = apply_recipe_to_loaded_image(image, {"adjustments": adjustments})
        # Denoising precedes sharpening. Compare well inside each region.
        np.testing.assert_array_equal(np.asarray(result)[:, :40], np.asarray(expected)[:, :40])
        np.testing.assert_array_equal(np.asarray(result)[:, 48:], np.asarray(expected)[:, 48:])


def test_range_detail_weights_follow_overlay_before_tone_through_resize():
    from detail import apply_detail

    image = _grain().convert("RGBA")
    image.putalpha(129)
    mask = _left_half_mask(*image.size)
    selection = {**_range(sharpen=100, exposure=2), "low": 50, "softness": 8}
    recipe = image_edits.normalize_recipe({
        "rotation": 90, "crop": {"x": .25, "y": .25, "w": .5, "h": .5},
        "local": {**_local([], feather=3), "ranges": [selection]},
    })
    coverage = image_edits.range_overlay_weight(image, recipe, mask, 0, .5, None)
    rendered = apply_recipe_to_loaded_image(
        image, recipe, max_size=24, detail_scale=.5, local_mask=mask,
    )
    del recipe["local"]["ranges"][0]["adjustments"]["sharpen"]
    toned = apply_recipe_to_loaded_image(image, recipe, max_size=24, detail_scale=.5, local_mask=mask)
    assert toned.size == rendered.size == (16, 24)
    # Compare the detail pass with the pre-tone overlay at output resolution.
    strength = np.asarray(Image.fromarray(coverage * 100).resize(toned.size, Image.Resampling.BILINEAR))
    assert np.any((strength > 0) & (strength < 100))
    expected = apply_detail(toned, sharpen=strength, scale=.5)
    np.testing.assert_array_equal(rendered, expected)
    assert np.all(np.asarray(rendered)[..., 3] == 129)


def test_range_denoise_cannot_change_globally_sharpened_neighbors(monkeypatch):
    import camera_denoise
    import detail

    image = _grain()
    mask = _left_half_mask(*image.size)
    for mode in ("standard", "camera"):
        settings = {"denoise_mode": mode, "sharpen": 90, "noise_reduction": 15}
        recipe = {"adjustments": settings, "local": {**_local([]), "ranges": [_range(noise_reduction=80)]}}
        baseline = np.asarray(apply_recipe_to_loaded_image(image, {"adjustments": settings}))
        result = np.asarray(apply_recipe_to_loaded_image(image, recipe, local_mask=mask))
        np.testing.assert_array_equal(result[:, 48:], baseline[:, 48:])
        assert result[:, :40].std() < baseline[:, :40].std()
        with monkeypatch.context() as patch:
            patch.setattr(image_edits, "_ADJUST_TILE_PIXELS", 192)
            patch.setattr(detail, "_DETAIL_TILE_PIXELS", 96)
            patch.setattr(camera_denoise, "_TILE_PIXELS", 288)
            tiled = apply_recipe_to_loaded_image(image, recipe, local_mask=mask)
            np.testing.assert_array_equal(tiled, result)
