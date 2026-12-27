"""Evaluate automatic denoising at native scale and in the final framing."""

import numpy as np
import pytest
from background_denoise import apply_background_denoise, protection_weight
from export import load_export_image
from float_image import FloatImage
from image_edits import apply_recipe_to_loaded_image
from PIL import Image
from publication_detail import background_amount, background_windows
from publication_edits import finish_background


def _grainy_frame(sigma):
    pixels = np.random.default_rng(13).normal(115, sigma, (600, 900, 3))
    pixels[255:345, 390:510] = 35
    return Image.fromarray(np.clip(pixels, 0, 255).astype("uint8"))


def test_native_noise_controls_strength_at_the_same_iso():
    mask = Image.new("L", (900, 600))
    mask.paste(255, (390, 255, 510, 345))
    recipe = {"adjustments": {"shadows": 55, "exposure": .35}}
    windows = background_windows(mask.size, recipe, mask)
    camera = {"camera_model": "NIKON Z 8", "camera_make": "Nikon", "iso": 900}
    amounts = [background_amount(_grainy_frame(sigma), windows, recipe, camera) for sigma in (0, 4, 13)]
    assert amounts[0] == 0 < amounts[1] < amounts[2] <= 85
    x = np.indices((600, 900))[1]
    foliage = Image.fromarray(np.where(x % 20 < 10, 50, 190).astype("uint8"))
    assert not background_amount(foliage, windows, recipe, camera)


def test_noisy_samples_cannot_approve_a_filter_that_leaves_the_render_unchanged():
    mask = Image.new("L", (1800, 1200))
    mask.paste(255, (700, 475, 1100, 725))
    recipe = {"adjustments": {"exposure": .25}}
    windows = background_windows(mask.size, recipe, mask)
    # Noise is confined to the sampled background. The denoiser estimates
    # negligible noise from its own grid across the whole frame.
    rng = np.random.default_rng(42)
    pixels = np.full((1200, 1800, 3), 110, dtype=np.uint8)
    for x, y, right, bottom in windows:
        pixels[y:bottom, x:right] = rng.normal(110, 10, (bottom - y, right - x, 3))
    image = Image.fromarray(pixels)
    with apply_recipe_to_loaded_image(image, recipe) as rendered:
        weight = protection_weight(mask, 1)
        with apply_background_denoise(rendered, weight, 85, 1, {}) as smoothed:
            np.testing.assert_array_equal(rendered, smoothed)
    assert not background_amount(image, windows, recipe, {})


def test_linear_raw_is_checked_after_lifting_shadows_and_requires_a_real_improvement(monkeypatch):
    mask = Image.new("L", (600, 400))
    mask.paste(255, (260, 160, 340, 240))
    windows = background_windows(mask.size, {}, mask)
    dark = FloatImage(np.random.default_rng(123).normal(.035, .002, (400, 600, 3)))
    assert not background_amount(dark, windows, {}, {})
    lifted = {"adjustments": {"exposure": .9}}
    assert background_amount(dark, windows, lifted, {}) > 0
    monkeypatch.setattr("publication_detail.apply_camera_denoise", lambda image, *a, **kw: image.copy())
    assert not background_amount(dark, windows, lifted, {})


def test_small_subject_gets_protected_after_crop_and_summary_matches(tmp_path, monkeypatch):
    from publication import Candidate, Publication
    from services.edit_suggestions import PublicationPlan

    image = _grainy_frame(12)
    # Give the dark subject real structure so the normal tone comparison
    # and crop safety checks run before measuring the chosen background.
    x = np.indices((90, 120))[1]
    pattern = Image.fromarray((38 + 20 * np.sin(x / 3)).astype("uint8"))
    image.paste(pattern, (390, 255))
    mask = Image.new("L", (2400, 1800))
    mask.paste(255, (1140, 855, 1260, 945))
    original = Image.new("RGB", mask.size, (249, 249, 249))
    original.paste(image, (750, 600))
    original.save(tmp_path / "frame.png")
    mask.save(tmp_path / "mask.png")
    photo = dict(id=1, width=2400, height=1800, filename="frame.png", folder_id=2,
                 working_copy_path=None, companion_path=None, exif_data=None)
    folder = {"id": 2, "path": str(tmp_path)}
    owner = {"path": str(tmp_path / "mask.png")}
    assert not background_windows(mask.size, {}, mask)
    crop = dict(x=750 / 2400, y=600 / 1800, w=900 / 2400, h=600 / 1800)
    base = {"version": 1, "crop": crop, "adjustments": {"exposure": .35, "shadows": 55}}
    run = Publication(None, str(tmp_path), {})
    candidate = Candidate(photo, 1., dict(x=.475, y=.475, w=.05, h=.05))
    plan = PublicationPlan(base, None, True)
    monkeypatch.setattr("publication.edit_suggestions.publication_plan", lambda *a, **kw: plan)
    version = run._best_render(candidate, photo, folder, None, mask, owner)
    assert version.automatic
    result = version.recipe
    assert "local" not in base
    assert result["crop"] == pytest.approx(crop, abs=1e-6)
    assert result["local"]["background_denoise"] > 0
    folders = {2: str(tmp_path)}
    with (load_export_image(photo, str(tmp_path), folders, recipe=base) as before,
          load_export_image(photo, str(tmp_path), folders, recipe=result) as after):
        a, b = np.asarray(before), np.asarray(after)
        np.testing.assert_array_equal(a[255:345, 390:510], b[255:345, 390:510])
        assert b[:, :300].std() < .8 * a[:, :300].std()
    run.versions[1] = version
    run.filenames[1] = photo["filename"]
    assert "Smooth background" in run.summary([1])["edits"][0]
    # Neither an ambiguous subject nor a saved edit permits this pass.
    plan = PublicationPlan(base, None, False)
    assert run._best_render(candidate, photo, folder, None, mask, owner).recipe == base
    plan = PublicationPlan(base, None, True)
    saved = run._best_render(candidate, photo, folder, base, mask, owner)
    assert not saved.automatic and saved.recipe == base


@pytest.mark.parametrize("mask", [None, Image.new("L", (900, 600)), Image.new("L", (900, 600), 255)])
def test_unusable_mask_skips_native_check(mask):
    assert not background_windows((900, 600), {}, mask)


def test_optional_native_check_keeps_recipe_on_failure_and_propagates_cancel(tmp_path, monkeypatch):
    mask = Image.new("L", (900, 600))
    mask.paste(255, (390, 255, 510, 345))
    recipe = {"adjustments": {"shadows": 55}}
    photo = dict(id=1, width=900, height=600, filename="offline.jpg")
    args = (recipe, photo, {"path": str(tmp_path)}, str(tmp_path), {}, mask)
    monkeypatch.setattr("publication_edits.load_image", lambda *a, **kw: None)
    assert finish_background(*args, lambda: None) == recipe
    preview = _grainy_frame(12)
    preview.info["vireo_aligned_rendition"] = "embedded-preview"
    monkeypatch.setattr("publication_edits.load_image", lambda *a, **kw: preview)
    monkeypatch.setattr("publication_edits.background_amount", lambda *a: pytest.fail("measured a fallback"))
    assert finish_background(*args, lambda: None) == recipe

    def cancel():
        raise InterruptedError("stop")

    with pytest.raises(InterruptedError):
        finish_background(*args, cancel)
