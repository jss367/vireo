# vireo/tests/test_keypoints.py
"""Tests for animal keypoint detection (eye-focus pipeline).

Keypoint-model inference is mocked at the onnxruntime.InferenceSession level
so these tests run without real model weights.
"""
import json
import os
import sys
from types import SimpleNamespace
from unittest.mock import MagicMock

import numpy as np
import pytest
from PIL import Image

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))


@pytest.mark.parametrize("score", [-0.1, 0.0, 0.5, 1.0, 1.0579406023025513])
def test_decoders_preserve_raw_scores(score):
    """Neither heatmaps nor SimCC are normalized or clipped by the decoder."""
    from keypoints import decode_heatmaps, decode_simcc

    heatmaps = np.full((1, 1, 2, 2), score - 1, dtype=np.float32)
    heatmaps[0, 0, 1, 1] = score
    assert decode_heatmaps(heatmaps)[0, 2] == pytest.approx(score)
    sx = np.array([[[score - 1, score + 0.2]]], dtype=np.float32)
    sy = np.array([[[score - 1, score]]], dtype=np.float32)
    assert decode_simcc(sx, sy, 256)[0, 2] == pytest.approx(score)


@pytest.mark.parametrize("output_type", ["heatmap", "simcc"])
@pytest.mark.parametrize("invalid", [float("nan"), float("inf"), -float("inf")])
def test_nonfinite_model_outputs_cannot_be_trusted(output_type, invalid):
    from keypoints import decode_heatmaps, decode_simcc
    from pipeline import _eye_candidates_in_mask

    values = np.full((1, 1, 2), invalid, dtype=np.float32)
    decoded = (decode_simcc(values, values, 2) if output_type == "simcc"
               else decode_heatmaps(values.reshape(1, 1, 1, 2)))
    x, y, score = decoded[0]
    assert _eye_candidates_in_mask(
        [{"name": "left_eye", "x": x, "y": y, "conf": score}],
        np.ones((2, 2), dtype=bool), 0.5,
    ) == []


def test_decode_heatmaps_maps_a_cell_to_its_center_at_the_model_stride():
    """A 256 px input gives 33 cells of 8 px, not 33 cells of 256 / 33 px."""
    from keypoints import decode_heatmaps

    heatmaps = np.zeros((1, 3, 33, 33), dtype=np.float32)
    heatmaps[0, 0, 0, 0] = 1.0
    heatmaps[0, 1, 20, 10] = 1.0   # row 20, column 10
    heatmaps[0, 2, 31, 31] = 1.0

    kps = decode_heatmaps(heatmaps)

    np.testing.assert_allclose(kps[0, :2], [4.0, 4.0])
    np.testing.assert_allclose(kps[1, :2], [84.0, 164.0])
    np.testing.assert_allclose(kps[2, :2], [252.0, 252.0])


def test_decode_heatmaps_reads_the_stride_it_is_given():
    from keypoints import decode_heatmaps

    heatmaps = np.zeros((1, 1, 64, 64), dtype=np.float32)
    heatmaps[0, 0, 5, 9] = 1.0

    np.testing.assert_allclose(decode_heatmaps(heatmaps, stride=4)[0, :2], [38.0, 22.0])


def test_decode_heatmaps_places_the_peak_within_its_cell_by_the_scores_around_it():
    from keypoints import decode_heatmaps

    heatmaps = np.zeros((1, 2, 33, 33), dtype=np.float32)
    # Two equal cells side by side: the feature is on their shared edge.
    heatmaps[0, 0, 12, 7] = heatmaps[0, 0, 12, 8] = 1.0
    # A weaker cell below the peak pulls it down by a quarter of a cell.
    heatmaps[0, 1, 12, 7] = 0.9
    heatmaps[0, 1, 13, 7] = 0.3

    kps = decode_heatmaps(heatmaps)

    np.testing.assert_allclose(kps[0, :2], [64.0, 100.0])
    np.testing.assert_allclose(kps[1, :2], [60.0, 102.0])
    assert kps[1, 2] == pytest.approx(0.9)


def test_decode_heatmaps_keeps_the_cell_center_when_no_score_is_positive():
    """Negative scores carry no weight, so a peak at or below zero stays put."""
    from keypoints import decode_heatmaps

    heatmaps = np.full((1, 2, 33, 33), -2.0, dtype=np.float32)
    heatmaps[0, 0, 4, 6] = -0.5
    heatmaps[0, 1, 4, 6] = 0.8
    heatmaps[0, 1, 4, 5] = -0.1

    kps = decode_heatmaps(heatmaps)

    np.testing.assert_allclose(kps[0, :2], [52.0, 36.0])
    np.testing.assert_allclose(kps[1, :2], [52.0, 36.0])


def test_decode_heatmaps_at_the_edge_uses_the_cells_that_exist():
    from keypoints import decode_heatmaps

    heatmaps = np.zeros((1, 1, 33, 33), dtype=np.float32)
    heatmaps[0, 0, 0, 32] = 1.0
    heatmaps[0, 0, 0, 31] = 1.0

    np.testing.assert_allclose(decode_heatmaps(heatmaps)[0, :2], [256.0, 4.0])


def test_detect_keypoints_decodes_a_superanimal_heatmap_at_its_stride(tmp_path, monkeypatch):
    """The eye lands on the feature after the crop, resize and inverse transform."""
    import keypoints as kp

    monkeypatch.setattr(kp, "MODELS_DIR", str(tmp_path))
    model_dir = tmp_path / "superanimal-bird"
    model_dir.mkdir()
    (model_dir / "model.onnx").write_bytes(b"fake")
    (model_dir / "config.json").write_text(json.dumps({
        "input_size": [1, 3, 256, 256], "mean": [0, 0, 0], "std": [1, 1, 1],
        "keypoints": ["bill", "left_eye"], "output_type": "heatmap",
    }))
    # A 512x512 box at (100, 40) is halved to fill the 256 px input. The eye's
    # cell (row 20, column 10) is centered on input pixel (84, 164), which is
    # image pixel (100 + 168, 40 + 328).
    heatmaps = np.zeros((1, 2, 33, 33), dtype=np.float32)
    heatmaps[0, 1, 20, 10] = 0.9
    mock_sess = MagicMock()
    mock_sess.run.return_value = [heatmaps]
    monkeypatch.setattr(kp, "_load_session", lambda name: mock_sess)

    result = kp.detect_keypoints(Image.new("RGB", (800, 600)), (100, 40, 612, 552), "superanimal-bird")

    eye = next(k for k in result if k["name"] == "left_eye")
    assert (eye["x"], eye["y"]) == pytest.approx((268.0, 368.0))
    assert eye["conf"] == pytest.approx(0.9)


def test_decode_simcc_picks_argmax():
    """decode_simcc returns (K, 3) with x, y in input pixels and min(conf_x, conf_y)."""
    from keypoints import decode_simcc

    K = 17
    simcc_x = np.zeros((1, K, 512), dtype=np.float32)
    simcc_y = np.zeros((1, K, 512), dtype=np.float32)
    # Eye 0 at (100, 50) in a 256x256 input image (simcc split ratio = 2.0).
    simcc_x[0, 0, 200] = 1.0  # x = 200 / 2.0 = 100 px
    simcc_y[0, 0, 100] = 1.0  # y = 100 / 2.0 = 50 px

    kps = decode_simcc(simcc_x, simcc_y, input_size=256, simcc_split_ratio=2.0)

    assert kps.shape == (K, 3)
    np.testing.assert_allclose(kps[0, :2], [100.0, 50.0], atol=0.5)
    assert kps[0, 2] == 1.0  # min(max(simcc_x), max(simcc_y))


def test_ensure_keypoint_weights_short_circuits_if_present(tmp_path, monkeypatch):
    """When both model.onnx and config.json exist, no download is triggered."""
    import keypoints as kp

    monkeypatch.setattr(kp, "MODELS_DIR", str(tmp_path))
    model_dir = tmp_path / "rtmpose-animal"
    model_dir.mkdir()
    (model_dir / "model.onnx").write_bytes(b"fake-onnx")
    (model_dir / "config.json").write_text("{}")

    # If the helper attempted a network download, hf_hub_download is what it
    # would reach for. Asserting no call here proves short-circuit behavior.
    called = {"count": 0}

    def _fail_hub(*args, **kwargs):
        called["count"] += 1
        raise AssertionError("Should not download when weights are present")

    monkeypatch.setattr(
        "huggingface_hub.hf_hub_download", _fail_hub, raising=False
    )

    path = kp.ensure_keypoint_weights("rtmpose-animal")
    assert path == str(model_dir / "model.onnx")
    assert called["count"] == 0


def test_ensure_keypoint_weights_missing_files_triggers_download(tmp_path, monkeypatch):
    """When weights are absent, helper calls hf_hub_download for each required file."""
    import keypoints as kp

    monkeypatch.setattr(kp, "MODELS_DIR", str(tmp_path))

    downloaded = []

    def _fake_hub_download(repo_id, filename, subfolder, **kwargs):
        downloaded.append((repo_id, subfolder, filename))
        # Return a path inside tmp_path acting as HF's cache location.
        cache = tmp_path / "_hfcache" / subfolder
        cache.mkdir(parents=True, exist_ok=True)
        dest = cache / filename
        dest.write_bytes(b"fake" if filename == "model.onnx" else b"{}")
        return str(dest)

    import huggingface_hub

    monkeypatch.setattr(huggingface_hub, "HfApi", lambda: SimpleNamespace(
        model_info=lambda _: SimpleNamespace(sha="a" * 40)))
    monkeypatch.setattr(
        huggingface_hub, "hf_hub_download", _fake_hub_download
    )

    onnx_path = kp.ensure_keypoint_weights("superanimal-bird")

    assert onnx_path == str(tmp_path / "superanimal-bird" / "model.onnx")
    # Both model.onnx and config.json must be fetched.
    names = {name for _, _, name in downloaded}
    assert names == {"model.onnx", "config.json"}
    # Both files land at the expected on-disk location.
    assert (tmp_path / "superanimal-bird" / "model.onnx").is_file()
    assert (tmp_path / "superanimal-bird" / "config.json").is_file()


def test_keypoint_retry_keeps_weights_downloaded_before_config_failure(tmp_path, monkeypatch):
    """Retrying a failed companion fetch must not retransmit the completed model."""
    from pathlib import Path

    import huggingface_hub
    import keypoints as kp

    monkeypatch.setattr(kp, "MODELS_DIR", str(tmp_path))
    downloads = []
    revisions = []
    server_revision = "a" * 40
    monkeypatch.setattr(huggingface_hub, "HfApi", lambda: SimpleNamespace(
        model_info=lambda _: SimpleNamespace(sha=server_revision)))

    def download(*, filename, local_dir, subfolder, **kwargs):
        downloads.append(filename)
        revisions.append(kwargs.get("revision"))
        if filename == "config.json" and downloads.count(filename) == 1:
            raise ConnectionError("config temporarily unavailable")
        destination = Path(local_dir) / subfolder / filename
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.write_bytes(b"completed weights" if filename == "model.onnx" else b"{}")
        return str(destination)

    monkeypatch.setattr(huggingface_hub, "hf_hub_download", download)
    with pytest.raises(RuntimeError, match="config temporarily unavailable"):
        kp.ensure_keypoint_weights("superanimal-bird")

    model_path = tmp_path / "superanimal-bird" / "model.onnx"
    assert model_path.read_bytes() == b"completed weights"
    assert not (model_path.parent / "config.json").exists()
    server_revision = "b" * 40
    assert kp.ensure_keypoint_weights("superanimal-bird") == str(model_path)
    assert downloads == ["model.onnx", "config.json", "config.json"]
    assert revisions == ["a" * 40] * 3
    assert model_path.read_bytes() == b"completed weights"
    assert (model_path.parent / "config.json").read_bytes() == b"{}"


def _write_rtmpose_config(model_dir):
    (model_dir / "config.json").write_text(json.dumps({
        "input_size": [1, 3, 256, 256],
        "mean": [123.675, 116.28, 103.53],
        "std": [58.395, 57.12, 57.375],
        "keypoints": [
            "left_eye", "right_eye", "nose", "neck", "root_of_tail",
            "left_shoulder", "left_elbow", "left_front_paw",
            "right_shoulder", "right_elbow", "right_front_paw",
            "left_hip", "left_knee", "left_back_paw",
            "right_hip", "right_knee", "right_back_paw",
        ],
        "output_type": "simcc",
        "simcc_split_ratio": 2.0,
    }))


def test_load_session_uses_cancellable_cache_coordination(tmp_path, monkeypatch):
    import contextlib

    import keypoints as kp

    model_name = "rtmpose-animal"
    model_dir = tmp_path / model_name
    model_dir.mkdir()
    (model_dir / "model.onnx").write_bytes(b"fake")
    fake_session = MagicMock()
    observed = []

    @contextlib.contextmanager
    def cache_guard(lock, *, label):
        observed.append((lock, label))
        with lock:
            yield

    monkeypatch.setattr(kp, "MODELS_DIR", str(tmp_path))
    monkeypatch.setattr(kp, "_sessions", {})
    monkeypatch.setattr(kp, "_locks", {})
    monkeypatch.setattr(
        kp.onnx_runtime, "acquire_session_cache_lock", cache_guard,
    )
    monkeypatch.setattr(
        kp.onnx_runtime, "create_session", lambda *_args, **_kwargs: fake_session,
    )

    assert kp._load_session(model_name) is fake_session
    assert observed == [(kp._locks[model_name], f"{model_name} keypoint session cache")]


def test_detect_keypoints_returns_named_keypoints_in_image_space(tmp_path, monkeypatch):
    """Eye coord lands correctly after crop + resize + pad + reverse transform."""
    import keypoints as kp

    monkeypatch.setattr(kp, "MODELS_DIR", str(tmp_path))
    model_dir = tmp_path / "rtmpose-animal"
    model_dir.mkdir()
    (model_dir / "model.onnx").write_bytes(b"fake")
    _write_rtmpose_config(model_dir)

    # Image is 512x512. Bbox covers the whole image, so scale is 256/512=0.5,
    # input crop is the whole image. Simcc peak at index 256 along each axis
    # => (256/2, 256/2) = (128, 128) in the 256x256 input. Inverse: divide by
    # scale (0.5) => (256, 256) in image space.
    K = 17
    simcc_x = np.zeros((1, K, 512), dtype=np.float32)
    simcc_y = np.zeros((1, K, 512), dtype=np.float32)
    simcc_x[0, 0, 256] = 0.9  # left_eye x
    simcc_y[0, 0, 256] = 0.9  # left_eye y

    mock_sess = MagicMock()
    mock_sess.run.return_value = [simcc_x, simcc_y]
    monkeypatch.setattr(kp, "_load_session", lambda name: mock_sess)

    img = Image.new("RGB", (512, 512), color=(128, 128, 128))
    bbox = (0, 0, 512, 512)

    result = kp.detect_keypoints(img, bbox, "rtmpose-animal")

    # Returns one dict per keypoint in the model's order.
    assert len(result) == K
    names = [k["name"] for k in result]
    assert "left_eye" in names
    left = [k for k in result if k["name"] == "left_eye"][0]
    assert abs(left["x"] - 256) < 5
    assert abs(left["y"] - 256) < 5
    assert left["conf"] > 0.85


def test_detect_keypoints_maps_bbox_offset_into_image_space(tmp_path, monkeypatch):
    """When the bbox is offset within the image, result coords include the offset."""
    import keypoints as kp

    monkeypatch.setattr(kp, "MODELS_DIR", str(tmp_path))
    model_dir = tmp_path / "rtmpose-animal"
    model_dir.mkdir()
    (model_dir / "model.onnx").write_bytes(b"fake")
    _write_rtmpose_config(model_dir)

    # 600x400 image, bbox (100, 50, 356, 306) — a 256x256 square offset by
    # (100, 50). Scale = 256 / 256 = 1.0. Simcc peak at index 100 => input
    # coord (50, 50). Inverse: + bbox origin => image coord (150, 100).
    K = 17
    simcc_x = np.zeros((1, K, 512), dtype=np.float32)
    simcc_y = np.zeros((1, K, 512), dtype=np.float32)
    simcc_x[0, 0, 100] = 0.75
    simcc_y[0, 0, 100] = 0.75

    mock_sess = MagicMock()
    mock_sess.run.return_value = [simcc_x, simcc_y]
    monkeypatch.setattr(kp, "_load_session", lambda name: mock_sess)

    img = Image.new("RGB", (600, 400), color=(200, 200, 200))
    bbox = (100, 50, 356, 306)

    result = kp.detect_keypoints(img, bbox, "rtmpose-animal")
    left = [k for k in result if k["name"] == "left_eye"][0]

    assert abs(left["x"] - 150) < 2
    assert abs(left["y"] - 100) < 2
