"""A focus reason is shown only where the measurement behind it means that.

The rows are shaped like real ones: an 8280x5520 frame holding a distant
bird a few dozen analysis pixels across still gets an eye keypoint (raw
score 0.6-0.75) and a high eye-window sharpness, because the 8-pixel window
is wider than its head and reads its outline against the sky.
"""

import io
import json

import pytest
import scoring
from highlights_payload import _highlight_score_bucket, focus_evidence
from PIL import Image
from services import keyword_tagging
from test_burst_evidence import _working_copy

FRAME = {"width": 8280, "height": 5520}


def _row(**fields):
    row = {
        **FRAME, "quality_score": 0.7, "subject_tenengrad": 30000.0, "bg_tenengrad": 15000.0,
        "crop_complete": 1.0, "subject_size": 0.02, "subject_clip_high": 0.0, "subject_clip_low": 0.0,
        "subject_y_median": 115.0, "subject_detail_px": 1500.0, "flag": "none",
    }
    row.update(fields)
    return row


def _perched(**fields):
    """A bird large in frame with a confidently located eye."""
    return _row(**{"eye_x": 0.495, "eye_y": 0.4, "eye_conf": 0.919, "eye_tenengrad": 209874.1,
                   "subject_box_w": 0.1605, "subject_box_h": 0.3212, **fields})


def _distant(**fields):
    """A soaring silhouette: 62 by 60 pixels on the 1024-pixel analysis frame."""
    return _row(**{"eye_x": 0.508, "eye_y": 0.412, "eye_conf": 0.741, "eye_tenengrad": 174761.2,
                   "subject_box_w": 0.0621, "subject_box_h": 0.0873, "subject_tenengrad": 92101.6,
                   "subject_detail_px": 501.3, **fields})


def test_the_eye_window_floor_sets_the_smallest_subject_an_eye_is_read_on():
    assert scoring.EYE_MIN_SUBJECT_SIDE_PX == 100
    assert scoring.subject_box_analysis_px(_distant()) == pytest.approx((59.6, 63.6), abs=0.1)
    assert scoring.eye_measurement_reliable(_perched())
    assert not scoring.eye_measurement_reliable(_distant())


@pytest.mark.parametrize("missing", [
    {"eye_x": None}, {"eye_conf": None}, {"subject_box_w": None}, {"width": None},
    {"eye_tenengrad": None}, {"eye_conf": float("nan")},
])
def test_an_eye_that_cannot_be_shown_located_on_a_large_subject_is_not_reliable(missing):
    assert not scoring.eye_measurement_reliable(_perched(**missing))


def test_a_small_frame_is_not_scaled_up_to_the_analysis_edge():
    row = _perched(width=800, height=600, subject_box_w=0.2, subject_box_h=0.2)
    assert scoring.subject_box_analysis_px(row) == pytest.approx((120, 160))


ROTATED = {"exif_data": json.dumps({"EXIF": {"Orientation": 6}})}


def _portrait(**fields):
    """A 6000x4000 sensor frame with a 0.1 by 0.2 box: 102 by 137 analysis
    pixels upright, but 68 by 205 when EXIF rotates the frame to portrait."""
    return _perched(width=6000, height=4000, subject_box_w=0.1, subject_box_h=0.2, **fields)


def test_the_box_is_sized_in_the_upright_frame_of_a_rotated_photo():
    assert scoring.subject_box_analysis_px(_portrait()) == pytest.approx((102.4, 136.5), abs=0.1)
    assert scoring.eye_measurement_reliable(_portrait())
    assert scoring.subject_box_analysis_px(_portrait(**ROTATED)) == pytest.approx((68.3, 204.8), abs=0.1)
    assert not scoring.eye_measurement_reliable(_portrait(**ROTATED))


def test_subject_focus_is_claimable_unless_the_subject_is_known_to_be_small():
    assert scoring.subject_focus_claimable({"subject_detail_px": 512.0})
    assert scoring.subject_focus_claimable({"subject_detail_px": None})
    assert not scoring.subject_focus_claimable({"subject_detail_px": 420.5})


def _scored(rows):
    photos = [{"id": index, **row, **focus_evidence(row)} for index, row in enumerate(rows)]
    _highlight_score_bucket(photos)
    return {photo["id"]: photo for photo in photos}


def test_distant_silhouettes_are_not_called_strong_eye_focus():
    soft_eye = _perched(eye_tenengrad=40000.0, subject_tenengrad=9000.0)
    scored = _scored([_perched(), soft_eye, _distant(), _distant(eye_tenengrad=151640.6)])

    assert "strong eye focus" in scored[0]["reasons"]
    for silhouette in (scored[2], scored[3]):
        assert not any("focus" in reason for reason in silhouette["reasons"])
    # The perched bird's eye is ranked against measured eyes only, so the
    # silhouettes' larger window readings cannot push it down the bucket.
    assert scored[0]["score_parts"]["focus"] == 0.75


def test_an_unreliable_eye_falls_back_to_the_subject_label_on_a_large_enough_subject():
    # 59 by 118 analysis pixels: too narrow for the eye window, 932 source
    # pixels long, so the subject measurement still speaks for it.
    tall = _row(eye_x=0.639, eye_y=0.916, eye_conf=0.652, eye_tenengrad=74773.1,
                subject_box_w=0.0577, subject_box_h=0.1722, subject_tenengrad=63179.0,
                subject_detail_px=932.6)
    scored = _scored([tall, _row(subject_tenengrad=9000.0), _row(subject_tenengrad=8000.0)])

    assert "strong focus" in scored[0]["reasons"]
    assert "strong eye focus" not in scored[0]["reasons"]


def test_a_blurred_speck_is_not_called_strong_focus():
    # No eye was located; 55 by 22 analysis pixels, 420 source pixels long.
    speck = _row(subject_box_w=0.0539, subject_box_h=0.0317, subject_tenengrad=83601.3,
                 bg_tenengrad=9098.5, subject_detail_px=420.5)
    scored = _scored([speck, _row(subject_tenengrad=9000.0), _row(subject_tenengrad=8000.0)])

    assert scored[0]["score_parts"]["focus"] >= 0.72
    assert not any("focus" in reason for reason in scored[0]["reasons"])


def _catalog_photo(db, fid, name, row, species="Turkey Vulture"):
    columns = ("width", "height", "quality_score", "subject_tenengrad", "bg_tenengrad", "crop_complete",
               "subject_size", "subject_clip_high", "subject_clip_low", "subject_y_median", "subject_detail_px",
               "eye_x", "eye_y", "eye_conf", "eye_tenengrad", "exif_data")
    pid = db.conn.execute(
        f"INSERT INTO photos (folder_id, filename, flag, mask_path, active_mask_variant, {', '.join(columns)}) "
        f"VALUES (?, ?, 'none', ?, 'sam2-small', {', '.join('?' for _ in columns)})",
        (fid, name, f"/masks/{name}.png", *(row.get(column) for column in columns)),
    ).lastrowid
    db.masks_features.upsert_mask(pid, "sam2-small", f"/masks/{name}.png", "megadetector-v6",
                                  (0.4, 0.3, row["subject_box_w"], row["subject_box_h"]))
    keyword_tagging.tag_photo(db, pid, db.keywords.add(species, is_species=True))
    return pid


def test_species_best_reads_the_eye_evidence_from_the_catalog(app_and_db):
    app, db = app_and_db
    fid = db.conn.execute("INSERT INTO folders (path, name, status) VALUES ('/trip', 'trip', 'ok')").lastrowid
    db.conn.execute("INSERT INTO workspace_folders (workspace_id, folder_id) VALUES (?, ?)", (db._ws_id(), fid))
    near = [_catalog_photo(db, fid, f"near{n}.jpg", _perched(eye_tenengrad=value), "Great Kiskadee")
            for n, value in enumerate((209874.1, 40000.0, 30000.0))]
    far = [_catalog_photo(db, fid, f"far{n}.jpg", _distant(eye_tenengrad=value))
           for n, value in enumerate((174761.2, 152576.7, 151640.6))]
    db.commit()

    data = app.test_client().get("/api/species-best", query_string={"per_species": 5}).get_json()
    reasons = {photo["id"]: photo["reasons"] for entry in data["species"] for photo in entry["photos"]}

    assert "strong eye focus" in reasons[near[0]]
    for pid in far:
        assert not any("focus" in reason for reason in reasons[pid])


def test_species_best_sizes_a_rotated_subject_in_its_upright_frame(app_and_db):
    app, db = app_and_db
    fid = db.conn.execute("INSERT INTO folders (path, name, status) VALUES ('/trip', 'trip', 'ok')").lastrowid
    db.conn.execute("INSERT INTO workspace_folders (workspace_id, folder_id) VALUES (?, ?)", (db._ws_id(), fid))
    values = (209874.1, 40000.0, 30000.0)
    upright = [_catalog_photo(db, fid, f"upright{n}.jpg", _portrait(eye_tenengrad=value), "Great Kiskadee")
               for n, value in enumerate(values)]
    rotated = [_catalog_photo(db, fid, f"rotated{n}.jpg", _portrait(eye_tenengrad=value, **ROTATED))
               for n, value in enumerate(values)]
    db.commit()

    data = app.test_client().get("/api/species-best", query_string={"per_species": 5}).get_json()
    reasons = {photo["id"]: photo["reasons"] for entry in data["species"] for photo in entry["photos"]}

    assert "strong eye focus" in reasons[upright[0]]
    for pid in rotated:
        assert "strong eye focus" not in reasons[pid]


def _subject_with_mask(app, db, pid, box, mask_box):
    """An active mask prompted with ``box`` and covering ``mask_box`` (pixels of 1024x683)."""
    from pathlib import Path

    masks = Path(app.config["DB_PATH"]).parent / "masks"
    masks.mkdir(exist_ok=True)
    path = masks / f"{pid}.sam2-small.png"
    mask = Image.new("L", (1024, 683), 0)
    mask.paste(255, mask_box)
    mask.save(path)
    db.detections.save(pid, [{"box": box, "confidence": .8, "category": "animal"}], detector_model="test")
    db.masks_features.upsert_mask(pid, "sam2-small", str(path), "test", tuple(box.values()))
    db.conn.execute("UPDATE photos SET mask_path=?, active_mask_variant='sam2-small' WHERE id=?", (str(path), pid))
    db.commit()


def _perched_photo(app_and_db, eye):
    """A tall perched bird whose head (red) is far above its box center (blue)."""
    app, db = app_and_db
    pid = db.photos.list_page()[0]["id"]
    path = _working_copy(app, db, pid, size=(3000, 2000))
    image = Image.new("RGB", (3000, 2000), "blue")
    image.paste("red", (1400, 300, 1600, 500))
    image.save(path, quality=95)
    _subject_with_mask(app, db, pid, {"x": .4, "y": .1, "w": .2, "h": .8}, (410, 68, 614, 615))
    db.conn.execute("UPDATE photos SET eye_x=?, eye_y=?, eye_conf=.92, eye_tenengrad=209874.1 WHERE id=?", (*eye, pid))
    db.commit()
    return app, db, pid


def _center_pixel(response):
    crop = Image.open(io.BytesIO(response.data))
    return crop.getpixel((crop.width // 2, crop.height // 2))


def test_head_crop_uses_the_photo_eye_that_lies_on_the_subject_mask(app_and_db):
    app, _db, pid = _perched_photo(app_and_db, (.5, .2))

    response = app.test_client().get(f"/photos/{pid}/focus-crop?size=256&source=working")

    assert response.status_code == 200
    assert response.headers["X-Vireo-Focus-Basis"] == "photo_eye"
    assert response.headers["X-Vireo-Focus-Eye-Status"] == "photo_level"
    assert response.headers["X-Vireo-Focus-Center"] == "0.5000,0.2000"
    assert "X-Vireo-Focus-Eye-Detail" not in response.headers
    red, _, blue = _center_pixel(response)
    assert red > 200 and blue < 40


@pytest.mark.parametrize("eye", [(.45, .2), (.9, .2)], ids=["inside the box, off the mask", "outside the box"])
def test_head_crop_ignores_a_photo_eye_that_is_not_on_the_subject_mask(app_and_db, eye):
    app, db, pid = _perched_photo(app_and_db, eye)
    if eye[0] < .5:
        # The mask leaves this corner of the box uncovered.
        path = db.masks_features.photo_mask_path(pid)
        mask = Image.open(path)
        mask.paste(0, (410, 68, 500, 300))
        mask.save(path)

    response = app.test_client().get(f"/photos/{pid}/focus-crop?size=256&source=working")

    assert response.headers["X-Vireo-Focus-Basis"] == "subject"
    assert response.headers["X-Vireo-Focus-Eye-Status"] == "unbound"
    red, _, blue = _center_pixel(response)
    assert blue > 200 and red < 40


def test_head_crop_does_not_use_the_photo_eye_for_a_named_detection(app_and_db):
    app, db, pid = _perched_photo(app_and_db, (.5, .2))
    detection_id = db.masks_features.active_prompt_detection(pid)["id"]

    response = app.test_client().get(
        f"/photos/{pid}/focus-crop?size=256&source=working&basis=head&detection_id={detection_id}")

    assert response.status_code == 200
    assert response.headers["X-Vireo-Focus-Basis"] == "subject"


def test_head_crop_stays_on_the_subject_when_the_mask_cannot_be_read(app_and_db, monkeypatch):
    import web.media_crops as media

    app, _db, pid = _perched_photo(app_and_db, (.5, .2))
    monkeypatch.setattr(media, "_read_mask_bytes", lambda path: None)

    response = app.test_client().get(f"/photos/{pid}/focus-crop?size=256&source=working")

    assert response.headers["X-Vireo-Focus-Basis"] == "subject"
    assert response.headers["X-Vireo-Focus-Eye-Status"] == "unbound"



@pytest.mark.parametrize("eye,expected", [((.5, .2), "photo_eye"), ((.9, .2), "subject")])
def test_default_mask_preserves_the_native_inspection_window(app_and_db, eye, expected):
    app, _, pid = _perched_photo(app_and_db, eye)
    client = app.test_client()
    url = f"/photos/{pid}/focus-crop?size=256&source=working"
    plain, overlay = client.get(url), client.get(url + "&mask=1")
    assert plain.status_code == overlay.status_code == 200
    assert overlay.headers["X-Vireo-Focus-Mask"] == "1"
    assert overlay.headers["X-Vireo-Focus-Basis"] == expected
    for key in ("Window", "Center", "Source", "Original-Scale", "Eye-Status", "Detection-Id"):
        assert overlay.headers["X-Vireo-Focus-" + key] == plain.headers["X-Vireo-Focus-" + key]
    assert "X-Vireo-Focus-Eye-Detail" not in overlay.headers
    assert client.get(url + "&mask=1&basis=subject").headers["X-Vireo-Focus-Basis"] == "subject"


def test_default_jpeg_overlay_uses_the_original_frame_with_an_unstamped_working_copy(app_and_db, tmp_path):
    from image_loader import RAW_DECODE_ALIGNED, load_image
    from PIL.PngImagePlugin import PngInfo

    app, db, pid = _perched_photo(app_and_db, (.5, .2))
    photo = db.photos.get(pid)
    folder = tmp_path / "jpeg-original"
    folder.mkdir()
    db.conn.execute("UPDATE folders SET path=? WHERE id=?", (str(folder), photo["folder_id"]))
    db.conn.execute("UPDATE photos SET filename='perched.jpg', extension='.jpg' WHERE id=?", (pid,))
    db.commit()
    path = folder / "perched.jpg"
    Image.new("RGB", (3000, 2000), "green").save(path)
    info = PngInfo()
    with load_image(path, max_size=None, raw_decode=RAW_DECODE_ALIGNED) as original:
        info.add_text("vireo_subject_frame_id", original.info["vireo_subject_frame_id"])
    mask_path = db.masks_features.photo_mask_path(pid)
    with Image.open(mask_path) as mask:
        mask.load()
        mask.save(mask_path, pnginfo=info)
    client = app.test_client()
    url = f"/photos/{pid}/focus-crop?size=256"
    plain, overlay = client.get(url), client.get(url + "&mask=1")
    assert overlay.status_code == plain.status_code == 200
    assert overlay.headers["X-Vireo-Focus-Source"] == plain.headers["X-Vireo-Focus-Source"] == "original"
    assert overlay.headers["X-Vireo-Focus-Window"] == plain.headers["X-Vireo-Focus-Window"]
    assert client.get(url + "&mask=1&source=working").status_code == 404
