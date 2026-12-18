"""HDR export through the job API, including clipped-highlight recovery."""

from pathlib import Path

import cv2
import numpy as np
import pytest
from PIL import Image
from services import photo_ingest, workspace_folders
from wait import wait_for_job_via_client


@pytest.fixture
def bracket(app_and_db, tmp_path):
    app, db = app_and_db
    fid = workspace_folders.add_folder(db, str(tmp_path))
    ids = []
    for i, shutter in enumerate((1.0, 0.25)):
        # The long exposure clips both bright patches to the same white.
        scene = np.tile([0.05, 0.5, 1.2, 2.4], (12, 12))
        encoded = 1.055 * np.minimum(scene * shutter, 1) ** (1 / 2.4) - 0.055
        path = tmp_path / f"frame{i}.png"
        Image.fromarray(np.rint(encoded * 255).astype(np.uint8)).convert("RGB").save(path)
        pid = photo_ingest.add_photo(db, fid, path.name, ".png", path.stat().st_size, 1)
        db.conn.execute("UPDATE photos SET shutter_speed=? WHERE id=?", (shutter, pid))
        ids.append(pid)
    db.commit()
    return app.test_client(), db, ids, tmp_path


@pytest.mark.parametrize("fmt", ["jpg", "hdr"])
def test_export_recovers_highlight_detail(bracket, fmt):
    client, _, ids, folder = bracket
    existing = folder / f"frame0_hdr.{fmt}"
    existing.write_bytes(b"existing")
    # The fixture's frames are flat color bars with nothing to align on.
    response = client.post("/api/jobs/hdr", json={"photo_ids": ids, "format": fmt, "reveal": False, "align": False})
    assert response.status_code == 200
    job = wait_for_job_via_client(client, response.json["job_id"])
    assert job["status"] == "completed", job
    output = Path(job["result"]["path"])
    assert output == folder / f"frame0_hdr_2.{fmt}"
    assert existing.read_bytes() == b"existing"
    pixels = cv2.imread(str(output), cv2.IMREAD_UNCHANGED)
    assert pixels.shape == (12, 48, 3)
    if fmt == "hdr":
        np.testing.assert_allclose(pixels[4, :4, 0], [0.05, 0.5, 1.2, 2.4], rtol=0.03)
    else:
        assert np.all(np.diff(pixels[4, :4, 0].astype(float)) > 0)


@pytest.mark.parametrize("shutter", [None, 1.0])
def test_invalid_bracket_saves_nothing(bracket, shutter):
    client, db, ids, folder = bracket
    db.conn.execute("UPDATE photos SET shutter_speed=? WHERE id=?", (shutter, ids[1]))
    db.commit()
    response = client.post("/api/jobs/hdr", json={"photo_ids": ids, "reveal": False})
    job = wait_for_job_via_client(client, response.json["job_id"])
    assert job["status"] == "failed"
    assert "shutter speed" in str(job["errors"])
    assert not list(folder.glob("*_hdr.*"))


def test_offline_originals_resolve_before_rendering_and_keep_source_name(tmp_path, monkeypatch):
    from types import SimpleNamespace

    import hdr_merge

    photos = {pid: {"id": pid, "filename": f"source{pid}.png", "extension": ".png", "folder_id": 99}
              for pid in (1, 2)}
    db = SimpleNamespace(photos=SimpleNamespace(get_by_ids=lambda ids: photos),
                         photo_metadata=SimpleNamespace(camera_data_by_ids=lambda ids: {
                             1: {"shutter_speed": .25, "iso": 100, "aperture": 4},
                             2: {"shutter_speed": 1., "iso": 100, "aperture": 4}}),
                         folders=SimpleNamespace(tree=lambda: []),
                         photo_visibility=SimpleNamespace(visible_photo_ids=lambda ids: ids))
    cache, output = tmp_path / "managed", tmp_path / "output"
    cache.mkdir()
    output.mkdir()
    cached = {pid: cache / f"cached{pid}.png" for pid in photos}
    for path in cached.values():
        path.write_bytes(b"synthetic original; decoder mocked")
    resolved, loaded = [], []

    def resolve(db_arg, photo, root, folders):
        assert db_arg is db and root == str(cache) and folders == {}
        resolved.append(photo["id"])
        return str(cached[photo["id"]]), True

    def merge(frames, *args, **kwargs):
        loaded.extend(frame.path for frame in frames)
        return np.full((1, 1, 3), .25, np.float32)

    monkeypatch.setattr(hdr_merge, "resolve_original_path", resolve)
    monkeypatch.setattr(hdr_merge, "_merge_frames", merge)
    options = dict(photo_ids=[1, 2], output_format="hdr", input_size=2048,
                   checkpoint=lambda: None, progress=lambda *args: None)
    result = hdr_merge.create_hdr(db, str(cache), destination=str(output), **options)
    assert resolved == [1, 2] and loaded == list(cached.values())
    assert Path(result["path"]).name == "source1_hdr.hdr"
    assert Path(result["path"]).parent == output
    assert all(path.read_bytes() == b"synthetic original; decoder mocked" for path in cached.values())
    with pytest.raises(ValueError, match="destination"):
        hdr_merge.create_hdr(db, str(cache), destination="", **options)
    monkeypatch.setattr(hdr_merge, "resolve_original_path", lambda *args: (str(cache / "missing.png"), False))
    with pytest.raises(ValueError, match="Original unavailable"):
        hdr_merge.create_hdr(db, str(cache), destination=str(output), **options)
    assert sorted(path.name for path in cache.iterdir()) == ["cached1.png", "cached2.png"]
    assert [path.name for path in output.iterdir()] == ["source1_hdr.hdr"]


def test_raw_and_rendered_frames_together_are_refused_before_decoding(bracket, monkeypatch):
    import hdr_merge

    client, db, ids, folder = bracket
    (folder / "frame1.png").rename(folder / "frame1.NEF")
    db.conn.execute("UPDATE photos SET filename='frame1.NEF', extension='.NEF' WHERE id=?", (ids[1],))
    db.commit()
    monkeypatch.setattr(hdr_merge, "load_image", lambda *args, **kwargs: pytest.fail("mixed bracket decoded"))
    monkeypatch.setattr(hdr_merge, "_load_raw", lambda *args, **kwargs: pytest.fail("mixed bracket decoded"))
    response = client.post("/api/jobs/hdr", json={"photo_ids": ids, "format": "hdr", "reveal": False})
    assert response.status_code == 200
    job = wait_for_job_via_client(client, response.json["job_id"])
    assert job["status"] == "failed"
    assert "not both" in str(job["errors"])
    assert not list(folder.glob("*_hdr.*"))


def natural_scene(height=240, width=360, seed=3):
    """Fine texture over broad shapes, in radiance up to about 4."""
    rng = np.random.default_rng(seed)
    noise = rng.random((height, width, 3)).astype(np.float32)
    scene = sum(cv2.GaussianBlur(noise, (0, 0), sigma) * gain for sigma, gain in ((1.2, 0.5), (8, 2.0), (30, 6.0)))
    scene -= scene.min()
    # Cubed, most of the scene is dark and a third of it is brighter than 1.
    return 4.0 * (scene / scene.max()) ** 3


def shifted(image, dx, dy):
    matrix = np.float32([[1, 0, dx], [0, 1, dy]])
    return cv2.warpAffine(image, matrix, image.shape[1::-1], flags=cv2.INTER_CUBIC, borderMode=cv2.BORDER_REFLECT)


def raw_frames(monkeypatch, scene, exposures, shifts=None, ceiling=1.0):
    """RAW frames of ``scene``: each records scene × exposure up to the
    sensor ceiling and distrusts what reached it."""
    import hdr_merge

    shifts = shifts or [(0, 0)] * len(exposures)
    decoded = {}
    for index, (exposure, (dx, dy)) in enumerate(zip(exposures, shifts, strict=True)):
        light = shifted(scene, dx, dy) * exposure
        clipped = (light >= ceiling).any(axis=2)
        decoded[f"frame{index}.nef"] = (np.minimum(light, ceiling), (~clipped).astype(np.float32)[:, :, None])
    monkeypatch.setattr(hdr_merge, "_load_raw", lambda frame, size: tuple(a.copy() for a in decoded[frame.name]))
    return [hdr_merge._Frame({"filename": name}, Path(name), exposure)
            for name, exposure in zip(decoded, exposures, strict=True)]


def merge(frames, **kwargs):
    import hdr_merge

    return hdr_merge._merge_frames(frames, 0, lambda: None, lambda *args: None, **kwargs)


def test_raw_bracket_recovers_what_the_long_exposure_clipped(monkeypatch):
    scene = natural_scene()
    frames = raw_frames(monkeypatch, scene, [1.0, 0.25, 0.0625])
    assert 0.15 < (scene >= 1.0).any(axis=2).mean() < 0.6
    # Relative to the longest exposure, the merge is the scene itself.
    np.testing.assert_allclose(merge(frames, align=False), scene, rtol=1e-4, atol=1e-5)


def test_raw_shadows_come_from_the_exposure_that_collected_the_most_light(monkeypatch):
    import hdr_merge

    scene = np.full((40, 40, 3), 0.02, dtype=np.float32)
    rng = np.random.default_rng(0)
    noisy = scene * 0.0625 + rng.normal(0, 0.002, scene.shape).astype(np.float32)
    frames = raw_frames(monkeypatch, scene, [1.0, 0.0625])
    trust = np.ones((40, 40, 1), dtype=np.float32)
    monkeypatch.setattr(hdr_merge, "_load_raw", lambda frame, size: (
        (scene.copy() if frame.exposure == 1.0 else noisy.copy()), trust.copy()))
    merged = merge(frames, align=False)
    # An equal-weight mean would carry half the short frame's noise (0.016).
    assert np.std(merged - scene) < 0.003


def test_where_every_frame_clipped_the_shortest_exposure_decides(monkeypatch):
    scene = np.full((8, 8, 3), 40.0, dtype=np.float32)
    frames = raw_frames(monkeypatch, scene, [1.0, 0.25])
    # Both frames record only their ceiling: 1.0 and, per unit exposure, 4.0.
    np.testing.assert_allclose(merge(frames, align=False), 4.0, rtol=1e-3)


def test_hand_held_frames_are_aligned_to_the_first(monkeypatch):
    scene = natural_scene()
    frames = raw_frames(monkeypatch, scene, [1.0, 0.25], shifts=[(0, 0), (7.0, -4.0)])
    inner = (slice(12, -12), slice(12, -12))
    as_shot = np.abs(merge(frames, align=False) - scene)[inner].mean()
    aligned = np.abs(merge(frames) - scene)[inner].mean()
    assert aligned < as_shot / 5
    assert aligned < 0.01


def test_a_shifted_frame_has_no_say_outside_its_own_edge(monkeypatch):
    scene = natural_scene()
    # A bright band at the right edge: the first exposure clips it, the second records it.
    scene[:, -30:] = np.linspace(1.5, 3.5, 30, dtype=np.float32)[None, :, None]
    frames = raw_frames(monkeypatch, scene, [1.0, 0.25], shifts=[(0, 0), (9.0, 0.0)])
    merged = merge(frames)
    rows = slice(20, -20)
    # Where the second frame covers the band, its measurement replaces the clipped one.
    assert np.abs(merged[rows, -28:-12] - scene[rows, -28:-12]).mean() < 0.05
    # Its last 9 columns lie outside the second frame, whose warp holds mirrored
    # pixels there. The first frame's clipped measurement stands.
    np.testing.assert_allclose(merged[rows, -7:], 1.0, atol=1e-3)


def test_a_frame_that_cannot_be_aligned_stops_the_merge(monkeypatch):
    import hdr_merge

    frames = raw_frames(monkeypatch, natural_scene(), [1.0, 0.25])
    trust = np.ones((240, 360, 1), dtype=np.float32)
    scenes = {1.0: natural_scene(), 0.25: natural_scene(seed=9)}
    monkeypatch.setattr(hdr_merge, "_load_raw", lambda frame, size: (
        np.minimum(scenes[frame.exposure] * frame.exposure, 1.0), trust.copy()))
    with pytest.raises(ValueError, match="Could not align frame1.nef.*Align hand-held frames"):
        merge(frames)
    # The same pair merges when told the frames need no alignment.
    assert merge(frames, align=False).shape == (240, 360, 3)


def test_load_raw_distrusts_saturated_sensels_in_the_decoded_orientation(monkeypatch, tmp_path):
    import hdr_merge
    import highlight_reconstruction
    import image_loader
    import rawpy
    from float_image import FloatImage

    saturated = np.zeros((40, 60), dtype=bool)
    saturated[:10, :20] = True  # top left of the sensor
    order = []

    class Raw:
        sizes = type("Sizes", (), {"flip": 5})()

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

    def decode(raw):
        order.append("decode")
        return FloatImage(np.full((60, 40, 3), 0.5, dtype=np.float32))

    monkeypatch.setattr(rawpy, "imread", lambda path: Raw())
    monkeypatch.setattr(highlight_reconstruction, "saturated_sensels", lambda raw: order.append("map") or saturated)
    monkeypatch.setattr(image_loader, "_postprocess_raw_linear", decode)
    frame = hdr_merge._Frame({"filename": "tall.nef"}, tmp_path / "tall.nef", 1.0)
    pixels, trust = hdr_merge._load_raw(frame, 0)
    # The map is read before the decode rebuilds those sensels.
    assert order == ["map", "decode"]
    assert pixels.shape == (60, 40, 3) and trust.shape == (60, 40, 1)
    # Turned a quarter turn counter-clockwise, the sensor's top left is the image's bottom left.
    assert trust[45:, :8].max() == 0.0
    assert trust[:30].min() == 1.0 and trust[:, 20:].min() == 1.0
    small, small_trust = hdr_merge._load_raw(frame, 30)
    assert small.shape == (30, 20, 3) and small_trust.shape == (30, 20, 1)
    assert small_trust[24:, :3].max() == 0.0 and small_trust[:12].min() == 1.0

    monkeypatch.setattr(highlight_reconstruction, "saturated_sensels", lambda raw: None)
    with pytest.raises(ValueError, match="tall.nef: Vireo cannot tell which pixels"):
        hdr_merge._load_raw(frame, 0)


def test_iso_counts_toward_the_exposure(bracket):
    client, db, ids, folder = bracket
    # The same shutter time at four times the ISO is two stops more exposure:
    # write the frames the fixture would for shutters 1.0 and 0.25.
    db.conn.execute("UPDATE photos SET shutter_speed=0.5, iso=200 WHERE id=?", (ids[0],))
    db.conn.execute("UPDATE photos SET shutter_speed=0.5, iso=50 WHERE id=?", (ids[1],))
    db.commit()
    response = client.post("/api/jobs/hdr", json={"photo_ids": ids, "format": "hdr", "reveal": False, "align": False})
    job = wait_for_job_via_client(client, response.json["job_id"])
    assert job["status"] == "completed", job
    assert job["result"]["aligned"] is False
    pixels = cv2.imread(job["result"]["path"], cv2.IMREAD_UNCHANGED)
    np.testing.assert_allclose(pixels[4, :4, 0], [0.05, 0.5, 1.2, 2.4], rtol=0.03)

    db.conn.execute("UPDATE photos SET iso=NULL WHERE id=?", (ids[1],))
    db.commit()
    response = client.post("/api/jobs/hdr", json={"photo_ids": ids, "format": "hdr", "reveal": False})
    job = wait_for_job_via_client(client, response.json["job_id"])
    assert job["status"] == "failed"
    assert "no recorded ISO" in str(job["errors"])


def test_summary_says_whether_frames_were_aligned():
    from job_summaries import describe_result

    result = {"path": "/pictures/a_hdr.jpg", "photo_count": 3, "width": 8000, "height": 5000}
    assert "aligned to the first photo" in str(describe_result("hdr", {**result, "aligned": True}, {}))
    assert "without alignment" in str(describe_result("hdr", {**result, "aligned": False}, {}))


def test_hdr_options_accept_full_size_and_an_align_switch():
    import panorama

    options = panorama.validate_options({"photo_ids": [1, 2], "input_size": 0, "align": False}, kind="hdr")
    assert options["input_size"] == 0 and options["align"] is False
    assert panorama.validate_options({"photo_ids": [1, 2]}, kind="hdr")["align"] is True
    assert "align" not in panorama.validate_options({"photo_ids": [1, 2]})
    with pytest.raises(ValueError, match="align"):
        panorama.validate_options({"photo_ids": [1, 2], "align": "no"}, kind="hdr")
