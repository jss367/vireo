"""Real stitching and safety regressions for panorama creation."""

from pathlib import Path
from unittest.mock import Mock

import cv2
import numpy as np
import panorama
import pytest
from PIL import Image
from services import photo_ingest, workspace_folders
from wait import wait_for_job_via_client
from web.background_jobs import JobCancelled


@pytest.fixture
def panorama_env(db, tmp_path):
    db.set_active_workspace(db.ensure_default_workspace())
    folder = tmp_path / "photos"
    folder.mkdir()
    fid = workspace_folders.add_folder(db, str(folder))
    rng = np.random.default_rng(42)
    scene = cv2.GaussianBlur(rng.integers(0, 256, (300, 900, 3), dtype=np.uint8), (5, 5), 0)
    ids = []
    for i, pixels in enumerate((scene[:, :600], scene[:, 300:])):
        path = folder / f"view{i}.png"
        Image.fromarray(pixels).save(path)
        ids.append(
            photo_ingest.add_photo(
                db, folder_id=fid,
                filename=path.name,
                extension=".png",
                file_size=path.stat().st_size,
                file_mtime=path.stat().st_mtime,
                width=600,
                height=300,
            )
        )
    return db, folder, ids


def run_panorama(env, **overrides):
    db, folder, ids = env
    kwargs = dict(
        photo_ids=ids,
        destination="",
        output_format="png",
        input_size=2048,
        config={},
        checkpoint=lambda: None,
        progress=lambda *args: None,
    )
    kwargs.update(overrides)
    return panorama.create_panorama(db, str(folder.parent), **kwargs)


@pytest.mark.parametrize("output_format", ["png", "jpg"])
def test_real_stitch_preserves_sources_and_existing_outputs(panorama_env, output_format):
    _, folder, _ = panorama_env
    originals = {p.name: p.read_bytes() for p in folder.iterdir()}
    existing = folder / f"view0_panorama.{output_format}"
    existing.write_bytes(b"existing panorama")
    result = run_panorama(panorama_env, output_format=output_format)
    assert result["photo_count"] == 2
    assert result["width"] > 800
    assert 270 < result["height"] < 330
    assert Path(result["path"]).name == f"view0_panorama_2.{output_format}"
    with Image.open(result["path"]) as img:
        assert img.size == (result["width"], result["height"])
        assert img.mode == "RGB"
        # Color channels are not reversed by the BGR stitching round trip.
        expected = np.asarray(Image.open(folder / "view0.png"))
        actual = np.asarray(img)
        assert np.abs(actual[150, 150].astype(float) - expected[150, 150]).mean() < 35
    assert existing.read_bytes() == b"existing panorama"
    for name, data in originals.items():
        assert (folder / name).read_bytes() == data


def test_unrelated_photos_fail_without_output(panorama_env):
    _, folder, _ = panorama_env
    for path in folder.glob("*.png"):
        Image.new("RGB", (600, 300), "blue").save(path)
    with pytest.raises(ValueError, match="overlap"):
        run_panorama(panorama_env)
    assert not list(folder.glob("*panorama*"))


@pytest.mark.parametrize("position", [0, 1, 2])
def test_no_silent_omission_of_selected_frames(panorama_env, position):
    db, folder, ids = panorama_env
    path = folder / "unrelated.png"
    Image.new("RGB", (600, 300), "blue").save(path)
    unrelated_id = photo_ingest.add_photo(
        db, folder_id=db.photos.get_by_ids(ids)[ids[0]]["folder_id"],
        filename=path.name, extension=".png", file_size=path.stat().st_size,
        file_mtime=path.stat().st_mtime, width=600, height=300,
    )
    selection = ids.copy()
    selection.insert(position, unrelated_id)
    # The real stitcher can align the overlapping pair and report success
    # while discarding this frame. No partial-selection panorama may be saved.
    originals = {p.name: p.read_bytes() for p in folder.iterdir()}
    with pytest.raises(ValueError, match="Could not stitch all selected photos.*unrelated.png") as refused:
        run_panorama(panorama_env, photo_ids=selection)
    # Only the photo that was left out is named.
    assert "view0.png" not in str(refused.value)
    assert not list(folder.glob("*panorama*"))
    for name, data in originals.items():
        assert (folder / name).read_bytes() == data


def test_cancel_after_save_removes_only_new_output(panorama_env):
    _, folder, _ = panorama_env
    existing = folder / "view0_panorama.png"
    existing.write_bytes(b"keep me")

    def checkpoint():
        if (folder / "view0_panorama_2.png").exists():
            raise JobCancelled()

    with pytest.raises(JobCancelled):
        run_panorama(panorama_env, checkpoint=checkpoint)
    assert not (folder / "view0_panorama_2.png").exists()
    assert existing.read_bytes() == b"keep me"


def test_missing_source_aborts_before_stitching(panorama_env, monkeypatch):
    _, folder, _ = panorama_env
    (folder / "view1.png").unlink()
    stitch = Mock()
    monkeypatch.setattr(cv2, "Stitcher_create", stitch)
    with pytest.raises(ValueError, match="view1.png: source file missing"):
        run_panorama(panorama_env)
    stitch.assert_not_called()


def test_missing_destination_not_recreated(panorama_env):
    _, folder, _ = panorama_env
    destination = folder / "offline"
    with pytest.raises(ValueError, match="unavailable"):
        run_panorama(panorama_env, destination=str(destination))
    assert not destination.exists()


def test_stitch_uses_edited_render_and_bounds_each_input(panorama_env, monkeypatch):
    db, folder, ids = panorama_env
    recipe = {"exposure": 1}
    from repositories.edits import EditsRepository

    monkeypatch.setattr(EditsRepository, "get_photo_recipes", lambda _self, _ids: {ids[0]: recipe})
    loader = Mock(side_effect=lambda *args, **kwargs: Image.new("RGB", (5000, 100), "red"))
    monkeypatch.setattr(panorama, "load_export_image", loader)
    stitcher = Mock()

    def estimate(images):
        assert all(img.shape[1] == 2048 for img in images)
        assert tuple(images[0][0, 0]) == (0, 0, 255)
        return 1

    stitcher.estimateTransform.side_effect = estimate
    monkeypatch.setattr(cv2, "Stitcher_create", lambda _: stitcher)
    with pytest.raises(ValueError, match="overlap"):
        run_panorama(panorama_env)
    assert loader.call_args_list[0].kwargs["recipe"] == recipe


@pytest.mark.parametrize(
    "body",
    [
        None,
        [],
        {},
        {"photo_ids": [1]},
        {"photo_ids": list(range(1, 14))},
        {"photo_ids": [1, 1]},
        {"photo_ids": [True, 2]},
        {"photo_ids": [1.5, 2]},
        {"photo_ids": [0, 2]},
        {"photo_ids": [1, 2], "destination": "relative"},
        {"photo_ids": [1, 2], "destination": []},
        {"photo_ids": [1, 2], "format": []},
        {"photo_ids": [1, 2], "input_size": True},
        {"photo_ids": [1, 2], "input_size": 100000},
        {"photo_ids": [1, 2], "reveal": "false"},
        {"photo_ids": [1, 2], "projection": "fisheye"},
        {"photo_ids": [1, 2], "projection": None},
    ],
)
def test_invalid_options(body):
    with pytest.raises(ValueError):
        panorama.validate_options(body)


def test_api_validation_and_workspace_boundaries(app_and_db):
    app, db = app_and_db
    client = app.test_client()
    for body in ([], {"photo_ids": [1]}, {"photo_ids": [1, 999999]}):
        assert client.post("/api/jobs/panorama", json=body).status_code == 400
    other_ws = db.create_workspace("Other")
    db.commit()
    db.set_active_workspace(other_ws)
    other_folder = workspace_folders.add_folder(db, "/other")
    foreign_id = photo_ingest.add_photo(db, folder_id=other_folder, filename="other.jpg", extension=".jpg", file_size=1, file_mtime=1)
    response = client.post("/api/jobs/panorama", json={"photo_ids": [1, foreign_id]})
    assert response.status_code == 400
    assert "current workspace" in response.json["error"]
    assert not app._job_runner.list_jobs()


def test_api_job_result_and_progress(app_and_db, tmp_path, monkeypatch):
    app, db = app_and_db
    captured = {}

    def create(thread_db, vireo_dir, **kwargs):
        captured.update(kwargs)
        captured["workspace_id"] = thread_db._active_workspace_id
        kwargs["checkpoint"]()
        kwargs["progress"](5, 5, "Panorama saved")
        return {"path": str(tmp_path / "panorama.png"), "photo_count": 2, "width": 900, "height": 300}

    monkeypatch.setattr(panorama, "create_panorama", create)
    client = app.test_client()
    response = client.post("/api/jobs/panorama", json={"photo_ids": [1, 2], "reveal": False})
    assert response.status_code == 200
    job = wait_for_job_via_client(client, response.json["job_id"])
    assert job["status"] == "completed", job
    assert captured["photo_ids"] == [1, 2]
    assert captured["workspace_id"] == db._active_workspace_id
    assert job["result"]["width"] == 900
    assert job["result"]["revealed"] is False
    assert job["progress"]["current"] == 5


def test_save_failure_removes_partial_file(panorama_env, monkeypatch):
    def failing_save(img, stream, *args, **kwargs):
        stream.write(b"partial")
        raise OSError("disk full")

    monkeypatch.setattr(Image.Image, "save", failing_save)
    with pytest.raises(OSError, match="disk full"):
        run_panorama(panorama_env)
    assert not list(panorama_env[1].glob("*panorama*"))


def test_panorama_summary_contains_output_path():
    from job_summaries import describe_result

    result = describe_result(
        "panorama", {"path": "/pictures/result.png", "photo_count": 3, "width": 8000, "height": 2000}, {}
    )
    assert "3 photos" in str(result)
    assert "/pictures/result.png" in str(result)


def test_options_carry_the_projection_only_for_a_panorama():
    body = {"photo_ids": [1, 2], "input_size": 0}
    assert panorama.validate_options(body)["projection"] == "spherical"
    assert panorama.validate_options(body)["input_size"] == 0
    assert panorama.validate_options({**body, "projection": "plane"})["projection"] == "plane"
    for kind in ("hdr", "focus-stack"):
        assert "projection" not in panorama.validate_options(body, kind=kind)


@pytest.mark.parametrize("projection", panorama.PROJECTIONS)
def test_each_projection_stitches_the_whole_selection(panorama_env, projection):
    _, folder, _ = panorama_env
    phases = []
    result = run_panorama(panorama_env, projection=projection, progress=lambda *args: phases.append(args))
    assert result["projection"] == projection
    assert result["photo_count"] == 2
    with Image.open(result["path"]) as img:
        pixels = np.asarray(img.convert("RGB"))
    # Two 600 px views of a 900 px scene, overlapping by 300.
    assert 800 < pixels.shape[1] < 1000
    # Both ends of the scene are in the picture: neither is left black.
    assert pixels[:, :200].mean() > 60 and pixels[:, -200:].mean() > 60
    assert (5, 7, "Blended 2 of 2 photos") in phases
    assert phases[-1] == (7, 7, "Panorama saved")


def test_full_size_asks_the_renderer_for_unreduced_photos(panorama_env, monkeypatch):
    sizes = []
    real_loader = panorama.load_export_image

    def loader(*args, **kwargs):
        sizes.append(kwargs["max_size"])
        return real_loader(*args, **kwargs)

    monkeypatch.setattr(panorama, "load_export_image", loader)
    result = run_panorama(panorama_env, input_size=0)
    assert sizes == [None, None]
    assert result["width"] > 800


def camera(focal, width, height, *, yaw=0.0, pitch=0.0):
    params = cv2.detail.CameraParams()
    params.focal, params.aspect = focal, 1.0
    params.ppx, params.ppy = width / 2, height / 2
    yaw_matrix, _ = cv2.Rodrigues(np.array([0.0, np.radians(yaw), 0.0]))
    pitch_matrix, _ = cv2.Rodrigues(np.array([np.radians(pitch), 0.0, 0.0]))
    params.R = (yaw_matrix @ pitch_matrix).astype(np.float32)
    return params


def test_view_angles_follow_the_cameras():
    import panorama_compose

    # A 90° wide, 53° tall view (focal = half the width).
    size = (2000, 1000)
    level = camera(1000, *size)
    off_axis, elevation = panorama_compose.view_angles([size], [level], 1.0)
    assert off_axis == pytest.approx(np.degrees(np.arctan(np.hypot(1000, 500) / 1000)), abs=0.1)
    assert elevation == pytest.approx(np.degrees(np.arctan(500 / 1000)), abs=0.1)
    # Turning a second camera 40° widens the view by 40°; tilting one 30° raises it by 30°.
    off_axis, _ = panorama_compose.view_angles([size, size], [level, camera(1000, *size, yaw=40)], 1.0)
    assert off_axis > 45 + 40
    _, elevation = panorama_compose.view_angles([size, size], [level, camera(1000, *size, pitch=30)], 1.0)
    assert elevation == pytest.approx(26.6 + 30, abs=0.2)
    # Cameras registered on half-size copies describe the same view.
    half = camera(500, 1000, 500)
    assert panorama_compose.view_angles([size], [half], 0.5) == pytest.approx(
        panorama_compose.view_angles([size], [level], 1.0), abs=0.1
    )


def test_a_projection_that_cannot_hold_the_view_is_refused():
    import panorama_compose

    size = (2000, 1000)
    narrow = [camera(3000, *size), camera(3000, *size, yaw=20)]
    wide = [camera(3000, *size), camera(3000, *size, yaw=70)]
    tall = [camera(3000, *size), camera(3000, *size, pitch=70)]
    for projection in panorama.PROJECTIONS:
        panorama_compose.check_view(projection, [size, size], narrow, 1.0)
    with pytest.raises(ValueError, match="flat projection holds up to 130°. Choose Cylindrical or Spherical"):
        panorama_compose.check_view("plane", [size, size], wide, 1.0)
    # A cylinder holds any width, and a sphere any view.
    panorama_compose.check_view("cylindrical", [size, size], wide, 1.0)
    with pytest.raises(ValueError, match="cylindrical projection holds up to 130°. Choose Spherical"):
        panorama_compose.check_view("cylindrical", [size, size], tall, 1.0)
    panorama_compose.check_view("spherical", [size, size], tall, 1.0)


def test_too_wide_a_view_saves_nothing(panorama_env, monkeypatch):
    import panorama_compose

    monkeypatch.setattr(panorama_compose, "view_angles", lambda *args: (80.0, 10.0))
    with pytest.raises(ValueError, match="cover about 160°"):
        run_panorama(panorama_env, projection="plane")
    assert not list(panorama_env[1].glob("*panorama*"))
    # The same photos stitch on a surface that holds the view.
    assert run_panorama(panorama_env, projection="cylindrical")["path"]


def test_a_panorama_too_large_to_blend_or_save_is_refused_before_blending(panorama_env, monkeypatch):
    import panorama_compose

    find_seams = Mock(side_effect=panorama_compose._find_seams)
    monkeypatch.setattr(panorama_compose, "_find_seams", find_seams)
    with monkeypatch.context() as patch:
        patch.setattr(panorama_compose, "MAX_OUTPUT_PIXELS", 100_000)
        with pytest.raises(ValueError, match=r"megapixels\), and Vireo blends up to 0 megapixels. Choose a smaller input size\.$"):
            run_panorama(panorama_env)
        with pytest.raises(ValueError, match="Choose a smaller input size, or a spherical projection"):
            run_panorama(panorama_env, projection="cylindrical")

    monkeypatch.setattr(panorama_compose, "JPEG_MAX_EDGE", 500)
    with pytest.raises(ValueError, match="a JPEG holds at most 500 on a side. Choose PNG"):
        run_panorama(panorama_env, output_format="jpg")
    find_seams.assert_not_called()
    assert not list(panorama_env[1].glob("*panorama*"))
    # PNG has no such limit.
    assert run_panorama(panorama_env, output_format="png")["width"] > 800
    find_seams.assert_called_once()


def test_the_largest_panorama_is_one_vireo_can_open(panorama_env, monkeypatch):
    import panorama_compose
    from PIL import Image

    # Pillow refuses to open images over twice MAX_IMAGE_PIXELS.
    assert panorama_compose.MAX_OUTPUT_PIXELS <= 2 * Image.MAX_IMAGE_PIXELS
    monkeypatch.setattr(panorama_compose, "_intrinsics", lambda *args: None)
    monkeypatch.setattr(panorama_compose, "_rotation", lambda *args: None)
    warper = Mock(warpRoi=lambda *args: (0, 0, 20_000, 9_000))
    with pytest.raises(ValueError, match=r"\(180 megapixels\), and Vireo blends up to 178 megapixels\. "):
        panorama_compose._output_box(warper, [(1, 1)], [object()], 1.0, "spherical", None)


def test_cancel_between_photos_stops_blending(panorama_env):
    blended = []

    def progress(current, total, phase):
        if phase.startswith("Blended"):
            blended.append(phase)

    def checkpoint():
        if blended:
            raise JobCancelled

    with pytest.raises(JobCancelled):
        run_panorama(panorama_env, checkpoint=checkpoint, progress=progress)
    assert blended == ["Blended 1 of 2 photos"]
    assert not list(panorama_env[1].glob("*panorama*"))


def test_compose_releases_each_photo_as_it_is_blended(panorama_env):
    import panorama_compose

    _, folder, _ = panorama_env
    images = [cv2.imread(str(path)) for path in sorted(folder.glob("view*.png"))]
    stitcher = cv2.Stitcher_create(cv2.Stitcher_PANORAMA)
    assert stitcher.estimateTransform(images) == 0
    held = []
    pixels = panorama_compose.compose(
        images, stitcher.cameras(), stitcher.workScale(), projection="spherical", max_edge=None,
        checkpoint=lambda: None, blended=lambda done: held.append(sum(image is not None for image in images)),
    )
    assert held == [1, 0]
    assert pixels.dtype == np.uint8 and pixels.shape[1] > 800


def test_panorama_summary_names_the_projection():
    from job_summaries import describe_result

    result = {"path": "/pictures/result.png", "photo_count": 3, "width": 8000, "height": 2000}
    assert "Flat projection" in str(describe_result("panorama", {**result, "projection": "plane"}, {}))
    assert "Cylindrical projection" in str(describe_result("panorama", {**result, "projection": "cylindrical"}, {}))
    # A result from before projections were recorded says nothing about one.
    assert "projection" not in str(describe_result("panorama", result, {}))
    assert "projection" not in str(describe_result("panorama", {"projection": "plane"}, {}))
