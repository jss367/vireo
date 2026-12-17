"""RAW local adjustments must stay on the subject in both coordinate systems."""

import cv2
import local_masks
import numpy as np
import pytest
import raw_mask_alignment as align
from float_image import FloatImage
from image_edits import apply_recipe_to_loaded_image
from PIL import Image


def _translation(dx):
    model = np.zeros((5, 2))
    model[0, 0] = dx
    return align.Registration(-model, model)


def _scene():
    rng = np.random.default_rng(3)
    gray = rng.integers(0, 256, (480, 720), dtype=np.uint8)
    return cv2.GaussianBlur(gray, (3, 3), .8)


@pytest.mark.parametrize("portrait", [False, True])
def test_fit_recovers_border_crop_and_radial_correction(portrait):
    reference = _scene()
    if portrait:
        reference = reference.T.copy()
    h, w = reference.shape
    y, x = np.indices((h, w), dtype=np.float32)
    u, v = x - (w - 1) / 2, y - (h - 1) / 2
    delta = .025 - .057 * (u * u + v * v) / max(w, h) ** 2
    sensor = cv2.remap(reference, x + u * delta, y + v * delta, cv2.INTER_LINEAR)
    fit = align.estimate_registration(reference, sensor)
    assert fit is not None
    mask = np.zeros_like(reference)
    mask[40:h - 70, 65:w - 110] = 255
    expected = cv2.remap(mask, x + u * delta, y + v * delta, cv2.INTER_LINEAR)
    actual = np.asarray(align.remap_mask(Image.fromarray(mask), fit.to_camera))
    assert np.abs(actual.astype(float) - expected).mean() < .4
    assert np.abs(mask.astype(float) - expected).mean() > 2


def test_reject_flat_identity_unrelated_and_excessive_displacement():
    gray = _scene()
    for target in (gray, np.full_like(gray, 20), np.flipud(gray), np.roll(gray, 36, axis=1)):
        assert align.estimate_registration(gray, target) is None


def test_embedded_reference_requires_near_full_upright_jpeg(monkeypatch):
    import contextlib
    import io
    from types import SimpleNamespace

    import rawpy
    from image_loader import embedded_mask_reference

    buf = io.BytesIO()
    exif = Image.Exif()
    exif[274] = 6
    Image.new("RGB", (720, 480)).save(buf, format="JPEG", exif=exif)
    thumb = SimpleNamespace(format=rawpy.ThumbFormat.JPEG, data=buf.getvalue())
    raw = SimpleNamespace(sizes=SimpleNamespace(width=720, height=480), extract_thumb=lambda: thumb)
    monkeypatch.setattr(rawpy, "imread", lambda _: contextlib.nullcontext(raw))
    with embedded_mask_reference("bird.nef", 240) as guide:
        assert guide.size == (160, 240) and guide.mode == "L"
    raw.sizes.width = 1000
    assert embedded_mask_reference("bird.nef", 240) is None


def test_linear_source_and_reference_recover_known_displacement(tmp_path, monkeypatch):
    import image_loader

    reference = _scene()
    sensor = np.roll(reference, 6, axis=1)
    linear = FloatImage(np.repeat((sensor[..., None] / 255) ** 2, 3, axis=2))
    monkeypatch.setattr(align, "_EDGE", reference.shape[1])
    monkeypatch.setattr(align, "embedded_mask_reference", lambda *_: Image.fromarray(reference))
    monkeypatch.setattr(image_loader, "_load_linear_cached", lambda *_: linear)
    path = tmp_path / "source.nef"
    path.touch()
    mask = Image.new("L", linear.size)
    mask.info["vireo_mask_frame"] = "camera_rendered"
    mask.paste(255, (40, 0, 170, 480))
    with image_loader.load_image(path, raw_decode=image_loader.RAW_DECODE_LINEAR) as loaded:
        result = align.sensor_mask(mask, loaded.info["vireo_linear_source"], loaded)
        assert result.getpixel((175, 200)) > 220
        assert result.getpixel((176, 200)) < 35


def test_only_tagged_masks_and_linear_raw_use_registration(tmp_path, monkeypatch):
    source = tmp_path / "photo.nef"
    source.write_bytes(b"one")
    calls = []

    def measure(path, linear):
        calls.append(path)
        return _translation(.02)

    monkeypatch.setattr(align, "_measure", measure)
    mask = Image.new("L", (200, 100))
    mask.paste(255, (50, 10, 100, 90))
    assert align.sensor_mask(mask, source) is mask
    mask.info["vireo_mask_frame"] = "camera_rendered"
    assert align.sensor_mask(mask, "other.jpg") is mask
    assert align.sensor_mask(mask, source).getpixel((102, 50)) == 255
    assert mask.getpixel((102, 50)) == 0
    assert align.sensor_mask(mask, source).getpixel((51, 50)) == 0
    assert calls == [source]
    source.write_bytes(b"version two")
    align.sensor_mask(mask, source)
    assert calls == [source, source]


def test_alignment_precedes_crop_and_applies_to_local_exposure(monkeypatch):
    image = FloatImage(np.full((100, 200, 3), .15, np.float32))
    image.info["vireo_linear_source"] = "bird.nef"
    mask = Image.new("L", image.size)
    mask.paste(255, (0, 0, 100, 100))
    recipe = {"crop": {"x": .25, "y": 0, "w": .5, "h": 1}, "local": {
        "mask": {"ref": "a1b2c3d4e5f6", "source_digest": "test"},
        "regions": [{"region": "subject", "adjustments": {"exposure": 1}}]}}
    monkeypatch.setattr(align, "registration_for", lambda *_: _translation(.02))
    out = apply_recipe_to_loaded_image(image, recipe, local_mask=mask)
    assert out.pixels[50, 53, 0] > out.pixels[50, 54, 0]
    assert mask.getpixel((100, 50)) == 0


def test_range_brush_is_registered_once_before_crop_and_survives_a_transfer(tmp_path, monkeypatch):
    from edit_recipe import normalize_recipe, recipe_to_json
    from image_edits import range_overlay_weight
    from masking import write_mask_png

    path = tmp_path / "mask.png"
    write_mask_png(np.ones((200, 300), dtype=bool), path, frame_id="frame")
    mask = local_masks.create_snapshot(photo_id=1, mask_row={"path": str(path)}, vireo_dir=tmp_path)
    monkeypatch.setattr(align, "registration_for", lambda *_: _translation(.03))
    stroke = local_masks.correct_snapshot(
        vireo_dir=tmp_path, photo_id=1, mask=mask, mode="add", radius=.015,
        points=[[.5, .5]], linear_source="bird.nef", new_range=True,
    )
    recipe = normalize_recipe({"crop": {"x": .25, "y": 0, "w": .5, "h": 1}, "local": {
        "mask": mask, "ranges": [{"name": "Eye", "region": "subject", "brush": {"ref": stroke["ref"]},
                                  "adjustments": {"exposure": 1}}]}})
    refs = local_masks.prepare_snapshot_transfer(tmp_path, 1, 2, [recipe_to_json(recipe)])
    assert refs == {mask["ref"], stroke["ref"]}
    local_masks.cleanup_snapshot_transfer(tmp_path, 1, 2, refs)
    snapshot = local_masks.load_snapshot(tmp_path, 2, recipe)
    image = FloatImage(np.full((200, 300, 3), .15, np.float32))
    image.info["vireo_linear_source"] = "bird.nef"
    overlay = range_overlay_weight(image, recipe, snapshot, 0, 1, None)
    assert overlay[100, 75] == 1 and overlay[100, 66] == overlay[100, 84] == 0
    rendered = apply_recipe_to_loaded_image(image, recipe, local_mask=snapshot)
    assert rendered.pixels[100, 75, 0] > rendered.pixels[100, 66, 0]


def test_brush_writes_camera_coordinates_and_keeps_frame_tags(tmp_path, monkeypatch):
    from masking import write_mask_png

    path = tmp_path / "mask.png"
    write_mask_png(np.zeros((200, 300), dtype=bool), path, frame_id="frame")
    snapshot = local_masks.create_snapshot(photo_id=1, mask_row={"path": str(path)}, vireo_dir=tmp_path)
    monkeypatch.setattr(align, "registration_for", lambda *_: _translation(.03))
    corrected = local_masks.correct_snapshot(
        vireo_dir=tmp_path, photo_id=1, mask=snapshot, mode="add", radius=.015,
        points=[[.5, .5]], linear_source="bird.nef",
    )
    painted = local_masks.load_snapshot(tmp_path, 1, {"local": {"mask": corrected}})
    assert "sensor_border" not in painted.info
    assert painted.info["vireo_mask_frame"] == "camera_rendered"
    assert painted.info["vireo_subject_frame_id"] == "frame"
    assert painted.getpixel((141, 100)) == 255 and painted.getpixel((150, 100)) == 0
    assert align.sensor_mask(painted, "bird.nef").getpixel((150, 100)) == 255
    assert local_masks.load_snapshot(tmp_path, 1, {"local": {"mask": snapshot}}).getbbox() is None


@pytest.mark.parametrize("missing", ["camera", "sensor"])
def test_registration_retries_unavailable_inputs_but_caches_rejected_fit(tmp_path, monkeypatch, missing):
    path = tmp_path / "source.nef"
    path.touch()
    mask = Image.new("L", (100, 60))
    mask.info["vireo_mask_frame"] = "camera_rendered"
    linear = FloatImage(np.full((60, 100, 3), .12, np.float32))
    monkeypatch.setattr(align, "_EDGE", 100)
    monkeypatch.setattr(align, "load_image", lambda *a, **kw: None)
    reads = []

    def camera(*_):
        reads.append(path)
        if missing == "camera" and len(reads) == 1:
            return None
        return Image.new("L", mask.size)

    monkeypatch.setattr(align, "embedded_mask_reference", camera)
    assert align.registration_for(mask, path) is None
    assert align.registration_for(mask, path, linear) is None
    assert align.registration_for(mask, path, linear) is None
    assert len(reads) == 2


@pytest.mark.parametrize(("mode", "initial", "target"), [("subtract", 255, 0), ("add", 0, 255)])
def test_brush_retains_unmapped_sensor_strip_across_snapshots(tmp_path, monkeypatch, mode, initial, target):
    from masking import write_mask_png

    path = tmp_path / "mask.png"
    write_mask_png(np.full((600, 1000), bool(initial)), path, frame_id="frame")
    original = local_masks.create_snapshot(photo_id=1, mask_row={"path": str(path)}, vireo_dir=tmp_path)
    monkeypatch.setattr(align, "registration_for", lambda mask, path, *_: _translation(.01) if path else None)

    def paint(mask, x, source):
        return local_masks.correct_snapshot(
            vireo_dir=tmp_path, photo_id=1, mask=mask, mode=mode, radius=.001,
            points=[[x, .5]], linear_source=source,
        )

    def read(mask):
        return local_masks.load_snapshot(tmp_path, 1, {"local": {"mask": mask}})

    stroke = paint(original, .003, "bird.nef")
    assert read(stroke).getpixel((3, 300)) == initial
    assert stroke["source_digest"] == original["source_digest"]
    for snapshot in [stroke, paint(stroke, .75, "bird.nef"), paint(stroke, .75, None)]:
        camera = read(snapshot)
        assert camera.info["vireo_subject_frame_id"] == "frame"
        sensor = align.sensor_mask(camera, "bird.nef")
        assert sensor.getpixel((3, 300)) == target
        assert sensor.getpixel((7, 300)) == initial
    assert align.sensor_mask(read(original), "bird.nef").getpixel((3, 300)) == initial


@pytest.mark.parametrize(("axis", "shift"), [(0, .01), (0, -.01), (1, .01), (1, -.01)])
def test_soft_stroke_crossing_camera_boundary_matches_direct_sensor_brush(axis, shift):
    model = np.zeros((5, 2))
    model[0, axis] = shift
    registration = align.Registration(-model, model)
    camera = Image.new("L", (1000, 600) if axis == 0 else (600, 1000), 255)
    expected = camera.copy()
    point = [300, 300]
    point[axis] = 8 if shift > 0 else 991
    local_masks._draw_optical_brush(camera, [point], 6, 0, .5, .65, None, registration)
    local_masks._blend_brush_stroke(expected, [point], 6, 0, .5, .65)
    sensor = align.remap_mask(camera, registration.to_camera, extend=True)
    # The optical brush rounds coverage to 8 bits before applying strength.
    np.testing.assert_allclose(np.asarray(sensor), np.asarray(expected), rtol=0, atol=1)
