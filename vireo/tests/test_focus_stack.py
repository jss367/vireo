"""Real alignment and merging, and safety regressions, for focus stacking."""

import shutil

import cv2
import focus_stack
import numpy as np
import panorama
import pytest
from PIL import Image
from services import photo_ingest, workspace_folders
from wait import wait_for_job_via_client
from web.background_jobs import JobCancelled

HEIGHT, WIDTH, FRAMES = 320, 480, 5


def make_bracket(shift=1.5):
    """A textured scene whose depth runs left to right, and a bracket of it.

    Frame ``i`` is sharp where the depth matches its focus and blurred in
    proportion to the distance elsewhere. Each frame is also magnified a
    little more than the last (focus breathing) and nudged, as a hand-held
    bracket is. Returns the frames and the all-sharp scene.
    """
    rng = np.random.default_rng(7)
    scene = cv2.GaussianBlur(rng.integers(0, 256, (HEIGHT, WIDTH, 3)).astype(np.float32), (0, 0), 1.5)
    depth = np.tile(np.linspace(0, 1, WIDTH, dtype=np.float32), (HEIGHT, 1))
    sigmas = np.linspace(0, 6, 9)
    blurred = [scene if s == 0 else cv2.GaussianBlur(scene, (0, 0), float(s)) for s in sigmas]
    frames = []
    for i in range(FRAMES):
        focus = i / (FRAMES - 1)
        level = np.abs(depth - focus) * (len(sigmas) - 1)
        frame = np.zeros_like(scene)
        for k, layer in enumerate(blurred):
            frame += layer * np.clip(1 - np.abs(level - k), 0, 1)[:, :, None]
        matrix = cv2.getRotationMatrix2D((WIDTH / 2, HEIGHT / 2), 0, 1 + 0.01 * focus)
        if i:
            matrix[:, 2] += rng.normal(0, shift, 2)
        frame = cv2.warpAffine(frame, matrix, (WIDTH, HEIGHT), flags=cv2.INTER_CUBIC, borderMode=cv2.BORDER_REFLECT)
        frames.append(np.clip(frame, 0, 255).astype(np.uint8))
    return frames, np.clip(scene, 0, 255).astype(np.uint8)


def psnr(a, b):
    return 10 * np.log10(255 ** 2 / np.mean((a.astype(np.float32) - b.astype(np.float32)) ** 2))


def merge(frames, **overrides):
    kwargs = dict(checkpoint=lambda: None, progress=lambda *args: None)
    kwargs.update(overrides)
    named = ((f"frame{i}.png", frame) for i, frame in enumerate(frames))
    return focus_stack.stack_frames(named, len(frames), **kwargs)


@pytest.fixture
def stack_env(db, tmp_path):
    db.set_active_workspace(db.ensure_default_workspace())
    folder = tmp_path / "photos"
    folder.mkdir()
    fid = workspace_folders.add_folder(db, str(folder))
    frames, scene = make_bracket()
    ids = []
    for i, pixels in enumerate(frames):
        path = folder / f"frame{i}.png"
        Image.fromarray(pixels).save(path)
        ids.append(
            photo_ingest.add_photo(
                db, folder_id=fid, filename=path.name, extension=".png",
                file_size=path.stat().st_size, file_mtime=path.stat().st_mtime,
                # Two frames share a capture second, as a fast bracket's do.
                timestamp=f"2026-05-01T10:00:0{i // 2}", width=WIDTH, height=HEIGHT,
            )
        )
    return db, folder, ids, scene


def run_stack(env, **overrides):
    db, folder, ids, _ = env
    kwargs = dict(
        photo_ids=ids, destination="", output_format="png", input_size=2048, config={},
        checkpoint=lambda: None, progress=lambda *args: None,
    )
    kwargs.update(overrides)
    return focus_stack.create_focus_stack(db, str(folder.parent), **kwargs)


def scene_area(merged, scene):
    """The part of the scene the merged photo shows, found by its centre."""
    height, width = merged.shape[:2]
    patch = merged[height // 2 - 40:height // 2 + 40, width // 2 - 40:width // 2 + 40]
    scores = cv2.matchTemplate(scene, patch, cv2.TM_CCOEFF_NORMED)
    _, _, _, (x, y) = cv2.minMaxLoc(scores)
    top, left = y - (height // 2 - 40), x - (width // 2 - 40)
    return slice(top, top + height), slice(left, left + width)


def test_merge_is_sharp_everywhere_and_matches_the_scene():
    frames, scene = make_bracket()
    merged = merge(frames)
    # The result keeps the first frame's framing, minus the border the more
    # magnified later frames do not cover.
    assert merged.shape[0] <= HEIGHT and merged.shape[1] <= WIDTH
    assert merged.shape[0] * merged.shape[1] > 0.9 * HEIGHT * WIDTH
    rows, cols = scene_area(merged, scene)
    truth = scene[rows, cols]
    best_single = max(psnr(frame[rows, cols], truth) for frame in frames)
    assert psnr(merged, truth) > best_single + 6
    assert psnr(merged, truth) > 32


def test_hand_held_shift_is_aligned():
    frames, scene = make_bracket(shift=10.0)
    merged = merge(frames)
    assert merged.shape[0] * merged.shape[1] > 0.7 * HEIGHT * WIDTH
    # Every column of the scene is in focus in some frame; a misaligned
    # merge would double edges and lose that detail.
    detail = cv2.Laplacian(merged.astype(np.float32).mean(axis=2), cv2.CV_32F).var()
    sharpest_frame = max(cv2.Laplacian(f.astype(np.float32).mean(axis=2), cv2.CV_32F).var() for f in frames)
    assert detail > 1.5 * sharpest_frame


def test_spilled_frames_give_the_same_result(monkeypatch):
    frames, _ = make_bracket()
    in_memory = merge(frames)
    monkeypatch.setattr(focus_stack, "IN_MEMORY_BYTES", 1)
    assert np.array_equal(merge(frames), in_memory)


def test_too_little_temporary_space_is_reported_before_any_work(monkeypatch):
    frames, _ = make_bracket()
    monkeypatch.setattr(focus_stack, "IN_MEMORY_BYTES", 1)
    monkeypatch.setattr(shutil, "disk_usage", lambda path: shutil._ntuple_diskusage(10, 10, 0))
    with pytest.raises(ValueError, match="temporary disk space"):
        merge(frames)


@pytest.mark.parametrize("position", [1, 4])
def test_unrelated_frame_is_refused(position):
    frames, _ = make_bracket()
    rng = np.random.default_rng(0)
    frames[position] = cv2.GaussianBlur(rng.integers(0, 256, frames[0].shape, dtype=np.uint8), (0, 0), 2)
    with pytest.raises(ValueError, match=f"Could not align frame{position}.png"):
        merge(frames)


def test_featureless_frame_is_refused():
    frames, _ = make_bracket()
    frames[2] = np.full_like(frames[2], 90)
    with pytest.raises(ValueError, match="Could not align frame2.png"):
        merge(frames)


def test_mismatched_dimensions_are_refused():
    frames, _ = make_bracket()
    frames[3] = frames[3][:, :-40]
    with pytest.raises(ValueError, match="matching dimensions"):
        merge(frames)


def test_common_box_trims_to_the_area_every_frame_covers():
    valid = np.ones((20, 30), dtype=np.uint8)
    valid[:3] = 0
    valid[:, -4:] = 0
    valid[19, 0] = 0
    top, bottom, left, right = focus_stack._common_box(valid)
    assert valid[top:bottom, left:right].all()
    assert (top, right) == (3, 26)
    assert (bottom - top) * (right - left) >= 16 * 25
    assert focus_stack._common_box(np.zeros((4, 4), dtype=np.uint8)) == (0, 0, 0, 0)


@pytest.mark.parametrize("output_format", ["png", "jpg"])
def test_job_saves_beside_the_first_frame_and_preserves_everything_else(stack_env, output_format):
    _, folder, _, scene = stack_env
    existing = folder / f"frame0_stack.{output_format}"
    existing.write_bytes(b"keep me")
    originals = {p.name: p.read_bytes() for p in folder.iterdir()}
    steps = []
    result = run_stack(stack_env, output_format=output_format, progress=lambda *args: steps.append(args))
    assert result["path"] == str(folder / f"frame0_stack_2.{output_format}")
    assert (result["photo_count"], result["first_photo"], result["last_photo"]) == (5, "frame0.png", "frame4.png")
    with Image.open(result["path"]) as saved:
        assert saved.size == (result["width"], result["height"])
    for name, data in originals.items():
        assert (folder / name).read_bytes() == data
    assert steps[-1] == (11, 11, "Focus stack saved")
    assert [s[0] for s in steps] == sorted(s[0] for s in steps)


def test_frames_are_merged_in_capture_order_whatever_the_selection_order(stack_env):
    _, _, ids, _ = stack_env
    first = run_stack(stack_env)
    shuffled = run_stack(stack_env, photo_ids=[ids[3], ids[0], ids[4], ids[2], ids[1]])
    assert shuffled["first_photo"] == "frame0.png"
    with Image.open(first["path"]) as a, Image.open(shuffled["path"]) as b:
        assert np.array_equal(np.asarray(a), np.asarray(b))


def test_unrelated_photo_saves_nothing(stack_env):
    _, folder, _, _ = stack_env
    rng = np.random.default_rng(1)
    Image.fromarray(rng.integers(0, 256, (HEIGHT, WIDTH, 3), dtype=np.uint8)).save(folder / "frame2.png")
    with pytest.raises(ValueError, match="Could not align frame2.png"):
        run_stack(stack_env)
    assert not list(folder.glob("*_stack*"))


def test_missing_source_names_the_photo(stack_env):
    _, folder, _, _ = stack_env
    (folder / "frame3.png").unlink()
    with pytest.raises(ValueError, match="frame3.png: source file missing"):
        run_stack(stack_env)
    assert not list(folder.glob("*_stack*"))


def test_cancel_while_blending_saves_nothing(stack_env):
    _, folder, _, _ = stack_env
    seen = []

    def progress(current, total, phase):
        seen.append(phase)

    def checkpoint():
        if "Blending" in seen:
            raise JobCancelled()

    with pytest.raises(JobCancelled):
        run_stack(stack_env, checkpoint=checkpoint, progress=progress)
    assert not list(folder.glob("*_stack*"))


def test_cancel_after_save_removes_only_the_new_output(stack_env):
    _, folder, _, _ = stack_env
    existing = folder / "frame0_stack.png"
    existing.write_bytes(b"keep me")

    def checkpoint():
        if (folder / "frame0_stack_2.png").exists():
            raise JobCancelled()

    with pytest.raises(JobCancelled):
        run_stack(stack_env, checkpoint=checkpoint)
    assert not (folder / "frame0_stack_2.png").exists()
    assert existing.read_bytes() == b"keep me"


def test_missing_destination_is_not_recreated(stack_env):
    _, folder, _, _ = stack_env
    destination = folder / "offline"
    with pytest.raises(ValueError, match="unavailable"):
        run_stack(stack_env, destination=str(destination))
    assert not destination.exists()


def test_full_size_asks_the_renderer_for_every_pixel(stack_env, monkeypatch):
    calls = []
    real = focus_stack.load_export_image

    def loader(photo, *args, **kwargs):
        calls.append(kwargs["max_size"])
        return real(photo, *args, **kwargs)

    monkeypatch.setattr(focus_stack, "load_export_image", loader)
    run_stack(stack_env, input_size=0)
    assert calls == [None] * 5


@pytest.mark.parametrize(
    "body",
    [
        {"photo_ids": [1]},
        {"photo_ids": list(range(1, 302))},
        {"photo_ids": [1, 2], "format": "hdr"},
        {"photo_ids": [1, 2], "input_size": 1024},
        {"photo_ids": [1, 2], "input_size": False},
    ],
)
def test_invalid_options(body):
    with pytest.raises(ValueError):
        panorama.validate_options(body, kind="focus-stack")


def test_options_accept_a_long_bracket_at_full_size():
    options = panorama.validate_options({"photo_ids": list(range(1, 301)), "input_size": 0}, kind="focus-stack")
    assert len(options["photo_ids"]) == 300
    assert options["input_size"] == 0
    # The other composites keep their own limits.
    with pytest.raises(ValueError, match="between 2 and 12"):
        panorama.validate_options({"photo_ids": list(range(1, 14))})
    with pytest.raises(ValueError, match="2048 or 4096"):
        panorama.validate_options({"photo_ids": [1, 2], "input_size": 0}, kind="hdr")


def test_api_validation_and_workspace_boundaries(app_and_db):
    app, db = app_and_db
    client = app.test_client()
    for body in ([], {"photo_ids": [1]}, {"photo_ids": [1, 999999]}, {"photo_ids": [1, 2], "format": "hdr"}):
        assert client.post("/api/jobs/focus-stack", json=body).status_code == 400
    assert not app._job_runner.list_jobs()


def test_api_job_result_and_progress(app_and_db, tmp_path, monkeypatch):
    app, db = app_and_db
    captured = {}

    def create(thread_db, vireo_dir, **kwargs):
        captured.update(kwargs)
        kwargs["checkpoint"]()
        kwargs["progress"](5, 5, "Focus stack saved")
        return {
            "path": str(tmp_path / "frame_stack.png"), "photo_count": 2, "width": 900, "height": 600,
            "first_photo": "a.jpg", "last_photo": "b.jpg",
        }

    monkeypatch.setattr(focus_stack, "create_focus_stack", create)
    client = app.test_client()
    response = client.post("/api/jobs/focus-stack", json={"photo_ids": [1, 2], "input_size": 0, "reveal": False})
    assert response.status_code == 200
    job = wait_for_job_via_client(client, response.json["job_id"])
    assert job["status"] == "completed", job
    assert job["type"] == "focus-stack"
    assert captured["photo_ids"] == [1, 2]
    assert captured["input_size"] == 0
    assert "config" in captured
    assert job["result"]["width"] == 900
    assert job["result"]["revealed"] is False
    assert job["progress"]["current"] == 5


def test_summary_names_the_output_and_the_frames():
    from job_summaries import describe_result

    result = describe_result(
        "focus-stack",
        {"path": "/pictures/a_stack.png", "photo_count": 12, "width": 4000, "height": 2600,
         "first_photo": "a.jpg", "last_photo": "l.jpg"},
        {},
    )
    assert "12 photos" in str(result)
    assert "/pictures/a_stack.png" in str(result)
    assert "a.jpg to l.jpg" in str(result)
    assert "No focus stack saved" in str(describe_result("focus-stack", {}, {}))
