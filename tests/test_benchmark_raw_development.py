"""Quality measurements must compare real, distinct renditions of the same frame."""

import numpy as np
import pytest
from PIL import Image

from scripts import benchmark_raw_development as bench


def test_decline_fallbacks_and_out_of_bounds_patches():
    image = Image.new("RGB", (420, 420))
    with pytest.raises(ValueError, match="Sensor decode"):
        bench._check_source(image, camera=False)
    with pytest.raises(ValueError, match="near-full"):
        bench._check_source(image, camera=True)
    with pytest.raises(ValueError, match="exceeds"):
        bench._patch(image, (.1, .1), 384)


def test_benchmark_renders_all_three_variants_without_overwriting_recipe(tmp_path, monkeypatch):
    from float_image import FloatImage

    (tmp_path / "sample.nef").touch()
    case = {"source": "sample.nef", "detail": [.5, .5], "smooth": [.25, .5],
            "recipe": {"adjustments": {"noise_reduction": 10}}}
    pixels = np.full((400, 400, 3), .12)
    pixels[:, 200:] = .35
    pixels += np.random.default_rng(1).normal(0, .009, pixels.shape)

    def load(path, max_size, raw_decode):
        if raw_decode == bench.RAW_DECODE_LINEAR:
            return FloatImage(pixels)
        jpeg = Image.new("RGB", (400, 400), "gray")
        jpeg.info["vireo_aligned_rendition"] = "embedded-preview"
        return jpeg

    monkeypatch.setattr(bench, "load_image", load)
    monkeypatch.setattr(bench.subprocess, "check_output", lambda _: b'[{"Make":"Nikon","Model":"Z 8","ISO":3200}]')
    result = bench.benchmark(case, tmp_path, tmp_path, 1)
    assert result["profile"] == "exact"
    assert result["jpeg"]["chroma_rms"] == 0
    assert result["camera"]["chroma_rms"] < result["off"]["chroma_rms"]
    assert result["raw_edge_ratio"] > .9
    assert case["recipe"]["adjustments"] == {"noise_reduction": 10}
    assert len(list(tmp_path.glob("*.png"))) == 6


def test_benchmark_rejects_reduced_preview_after_failed_demosaic(tmp_path, monkeypatch):
    import contextlib
    import io
    from types import SimpleNamespace

    import rawpy
    from image_loader import RAW_DECODE_CAMERA_RENDERED

    path = tmp_path / "sample.nef"
    path.touch()
    data = io.BytesIO()
    Image.new("RGB", (480, 400)).save(data, "JPEG")
    thumb = SimpleNamespace(format=rawpy.ThumbFormat.JPEG, data=data.getvalue())

    def fail(**kwargs):
        raise RuntimeError("demosaic unavailable")

    raw = SimpleNamespace(sizes=SimpleNamespace(width=960, height=800), extract_thumb=lambda: thumb, postprocess=fail)
    monkeypatch.setattr(rawpy, "imread", lambda _: contextlib.nullcontext(raw))
    monkeypatch.setattr(bench.subprocess, "check_output", lambda _: b'[{"Make":"Nikon","Model":"Z 8","ISO":3200}]')
    with bench.load_image(path, raw_decode=RAW_DECODE_CAMERA_RENDERED) as preview:
        assert preview.info["vireo_aligned_rendition"] == "embedded-preview"
        assert preview.size == (480, 400)
    with pytest.raises(ValueError, match="near-full"):
        bench.benchmark({"source": path.name, "detail": [.5, .5]}, tmp_path, tmp_path, 1)
    assert not list(tmp_path.glob("*.png"))


def test_publication_replays_local_reference_and_reports_failed_gate(tmp_path, monkeypatch):
    import hashlib

    from float_image import FloatImage

    (tmp_path / "sample.nef").touch()
    mask = Image.new("L", (420, 420))
    mask.paste(255, (100, 100, 320, 320))
    mask.save(tmp_path / "mask.png")
    ref = hashlib.sha1((tmp_path / "mask.png").read_bytes()).hexdigest()[:12]
    snapshot = {"ref": ref, "source_digest": "sha1:" + "a" * 40}
    pixels = np.random.default_rng(1).normal(.25, .015, (420, 420, 3))
    pixels[200:] += .15
    case = {"source": "sample.nef", "detail": [.5, .5], "smooth": [.5, .24],
            "recipe": {"version": 1, "adjustments": {"denoise_mode": "camera", "noise_reduction": 30}},
            "mask": "mask.png", "snapshot": snapshot, "min_edge_ratio": .97, "max_chroma_ratio": .4}
    case["approved"] = {"adjustments": {"denoise_mode": "camera", "noise_reduction": 90},
                        "local": {"mask": snapshot,
                                  "regions": [{"region": "background", "adjustments": {"noise_reduction": 10}}]}}
    monkeypatch.setattr(bench, "load_image", lambda *a, **kwargs: FloatImage(pixels))
    monkeypatch.setattr(bench.subprocess, "check_output", lambda _: b'[{"ISO":5600}]')
    result = bench.benchmark(case, tmp_path, tmp_path, 1)
    assert result["automatic"]["edge_ratio"] == 1
    assert "automatic left excess color noise" in result["failures"]
    assert result["approved"]["chroma_rms"] < result["before"]["chroma_rms"]
    (tmp_path / "mask.png").write_bytes(b"changed")
    with pytest.raises(ValueError, match="Mask changed"):
        bench.benchmark(case, tmp_path, tmp_path, 1)


def test_subject_benchmark_refits_from_raw_and_flags_lost_face_and_water(tmp_path, monkeypatch):
    from float_image import FloatImage

    pixels = np.full((420, 420, 3), .8)
    pixels[80:340, 80:340] = .01
    mask = Image.new("L", (420, 420))
    mask.paste(255, (80, 80, 340, 340))
    monkeypatch.setattr(bench, "load_image", lambda *a, **kw: FloatImage(pixels.copy()))
    case = {
        "snapshot": {"ref": "a" * 12, "source_digest": "test"},
        "size": [420, 420], "detail": [.5, .5],
        "approved": {"adjustments": {"exposure": -3}},
        "subject_tone": {
            "patches": {"face": {"box": [150, 150, 20, 20], "min": 200, "max": 255}},
            "max_near_white": 0.01,
        },
    }
    pixels[:50] = 2
    failures = []
    result = bench._subject_tone(case, FloatImage(pixels), mask, tmp_path / "sample.nef", {},
                                 tmp_path / "sample", failures)
    assert result["recipe"]["adjustments"]["exposure"] != -3
    assert result["recipe"]["local"]["ranges"]
    assert failures == ["Subject tone brightness changed in face", "Subject tone washed out the background"]
    assert (tmp_path / "sample-subject.png").exists()
