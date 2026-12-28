"""Focus evidence fails closed on stale associations; manual inspection is independent."""
import io

import pytest
from focus_crop import focus_evidence_headers, focus_point, valid_subject_box, validate_raster_geometry
from PIL import Image
from services import workspace_folders
from test_burst_evidence import _working_copy


def test_eye_must_belong_to_selected_subject():
    boxes = [dict(category='animal', detector_model='test', box_x=.1, box_y=.1, box_w=.2, box_h=.2),
             dict(category='animal', detector_model='test', box_x=.7, box_y=.7, box_w=.2, box_h=.2)]
    photo = dict(eye_x=.8, eye_y=.8, eye_tenengrad=999)
    assert focus_point(photo, boxes, 'auto', eye_enabled=True) == ((.2, .2), 'subject')
    with pytest.raises(ValueError, match='No eye'):
        focus_point(photo, boxes, 'eye', eye_enabled=True)
    assert focus_point(photo, boxes[::-1], 'eye', eye_enabled=True) == ((.8, .8), 'eye')
    assert focus_point(photo, boxes, 'auto', eye_enabled=True, point=(.8, .8)) == ((.8, .8), 'point')


@pytest.mark.parametrize('values', [(0, 0, 0, .2), (-.1, .1, .2, .2), (.9, 0, .2, .2), (0, 0, float('nan'), .2), (0, 0, .2, float('inf'))])
def test_invalid_boxes_are_not_clamped_into_evidence(values):
    assert not valid_subject_box(dict(zip(('box_x', 'box_y', 'box_w', 'box_h'), values, strict=True)))


def test_upright_geometry_allows_exif_rotation_but_not_a_cropped_raster():
    validate_raster_geometry((2000, 3000), {'width': 6000, 'height': 4000})
    with pytest.raises(ValueError, match='geometry'):
        validate_raster_geometry((3000, 1000), {'width': 6000, 'height': 4000})


def test_stale_mask_and_invalid_primary_require_explicit_inspection(app_and_db):
    app, db = app_and_db
    pid = db.photos.list_page()[0]['id']
    _working_copy(app, db, pid)
    client = app.test_client()
    db.conn.execute('UPDATE photos SET mask_path=?, eye_x=.7, eye_y=.5, eye_tenengrad=50 WHERE id=?', ('missing-mask.png', pid))
    db.commit()
    assert client.get(f'/photos/{pid}/focus-crop').status_code == 404
    assert client.get(f'/photos/{pid}/focus-crop?basis=eye').status_code == 404
    masked = client.get(f'/photos/{pid}/focus-crop?center=.75,.25&size=128&mask=1')
    assert masked.status_code == 404
    assert 'stale' in masked.get_json()['error']
    manual = client.get(f'/photos/{pid}/focus-crop?center=.75,.25&size=128')
    assert manual.status_code == 200
    assert manual.headers['X-Vireo-Focus-Basis'] == 'point'
    assert manual.headers['X-Vireo-Focus-Mask'] == '0'
    assert Image.open(io.BytesIO(manual.data)).size == (128, 128)
    db.conn.execute('UPDATE photos SET mask_path=NULL WHERE id=?', (pid,))
    db.detections.save(pid, [{'box': {'x': .1, 'y': .2, 'w': -.1, 'h': .2}, 'confidence': .9, 'category': 'animal'}], detector_model='test')
    db.commit()
    assert client.get(f'/photos/{pid}/focus-crop').status_code == 404
    assert client.get(f'/photos/{pid}/focus-crop?center=.3,.2').status_code == 200


def test_crop_raster_rejects_subject_coordinates_and_reports_native_scale(app_and_db):
    app, db = app_and_db
    pid = db.photos.list_page()[0]['id']
    _working_copy(app, db, pid, size=(1200, 400))
    db.conn.execute('UPDATE photos SET width=6000,height=4000 WHERE id=?', (pid,))
    db.detections.save(pid, [{'box': {'x': .1, 'y': .2, 'w': .2, 'h': .2}, 'confidence': .9, 'category': 'animal'}], detector_model='test')
    db.commit()
    client = app.test_client()
    assert client.get(f'/photos/{pid}/focus-crop?source=working').status_code == 404
    manual = client.get(f'/photos/{pid}/focus-crop?source=working&center=.3,.2')
    assert manual.status_code == 200
    assert manual.headers['X-Vireo-Focus-Original-Scale'] == 'unknown'
    assert manual.headers['X-Vireo-Focus-Raster-Size'] == '1200,400'
    assert manual.headers['X-Vireo-Focus-Source'] == 'working_copy'


def test_exif_upright_subject_and_manual_center_hit_same_pixels(app_and_db, tmp_path):
    from services import photo_ingest
    app, db = app_and_db
    folder = workspace_folders.add_folder(db, str(tmp_path), name='EXIF focus')
    path = tmp_path / 'portrait.jpg'
    image = Image.new('RGB', (600, 400), 'blue')
    image.paste('red', (100, 50, 200, 150))
    exif = image.getexif()
    exif[274] = 6
    image.save(path, exif=exif)
    pid = photo_ingest.add_photo(db, folder_id=folder, filename=path.name, extension='.jpg', file_size=path.stat().st_size, file_mtime=path.stat().st_mtime)
    db.conn.execute('UPDATE photos SET width=600,height=400 WHERE id=?', (pid,))
    db.detections.save(pid, [{'box': {'x': .6, 'y': .15, 'w': .3, 'h': .2}, 'confidence': .9, 'category': 'animal'}], detector_model='test')
    db.commit()
    for query in ('basis=subject', 'center=.75,.25'):
        response = app.test_client().get(f'/photos/{pid}/focus-crop?source=original&size=128&{query}')
        assert response.status_code == 200
        assert response.headers['X-Vireo-Focus-Raster-Size'] == '400,600'
        crop = Image.open(io.BytesIO(response.data))
        red, green, blue = crop.getpixel((64, 64))
        assert red > 200 and blue < 40


def test_overlapping_boxes_do_not_authorize_unbound_legacy_eye(app_and_db):
    app, db = app_and_db
    pid = db.photos.list_page()[0]['id']
    _working_copy(app, db, pid)
    db.detections.save(pid, [
        {'box': {'x': .1, 'y': .1, 'w': .6, 'h': .6}, 'confidence': .9, 'category': 'animal'},
        {'box': {'x': .2, 'y': .2, 'w': .6, 'h': .6}, 'confidence': .8, 'category': 'animal'},
    ], detector_model='test')
    db.commit()
    db.conn.execute('UPDATE photos SET eye_x=.5,eye_y=.5,eye_tenengrad=999 WHERE id=?', (pid,))
    db.commit()
    client = app.test_client()
    assert client.get(f'/photos/{pid}/focus-crop?basis=eye').status_code == 404
    response = client.get(f'/photos/{pid}/focus-crop')
    assert response.status_code == 200
    assert response.headers['X-Vireo-Focus-Basis'] == 'subject'
    assert response.headers['X-Vireo-Focus-Eye-Status'] == 'unbound'
    assert response.headers['X-Vireo-Focus-Subject-Box'] == '0.1,0.1,0.6,0.6'
    assert response.headers['X-Vireo-Focus-Detection-Id']


@pytest.mark.parametrize('status', ['disabled', 'model_unavailable', 'identity_unavailable', 'not_located'])
def test_focus_evidence_reports_missing_eye_reason_and_exact_subject(status):
    box = dict(id=42, detector_confidence=.052, category='animal', detector_model='test',
               box_x=.1, box_y=.1, box_w=.2, box_h=.2)
    photo = dict(eye_x=None, eye_y=None, eye_tenengrad=None, eye_status=status)
    headers = focus_evidence_headers(photo, [box], bound=True)
    assert headers['X-Vireo-Focus-Eye-Status'] == status
    assert headers['X-Vireo-Focus-Detection-Id'] == '42'
    assert headers['X-Vireo-Focus-Detection-Confidence'] == '0.052'
    photo.update(eye_x=.2, eye_y=.2, eye_tenengrad=50, eye_status='measured')
    assert focus_evidence_headers(photo, [box], bound=True)['X-Vireo-Focus-Eye-Status'] == 'located'
    # A legacy eye or a sibling's eye cannot authorize an automatic head view.
    assert focus_evidence_headers(photo, [box])['X-Vireo-Focus-Eye-Status'] == 'unbound'
    photo.update(eye_x=.8, eye_y=.8)
    assert focus_evidence_headers(photo, [box], bound=True)['X-Vireo-Focus-Eye-Status'] == 'not_located'


@pytest.mark.parametrize("query", ["", "?center=.75,.25&mask=1"])
def test_primary_changed_while_decoding_does_not_serve_old_association(app_and_db, monkeypatch, query):
    import web.media_crops as media
    app, db = app_and_db
    pid = db.photos.list_page()[0]['id']
    _working_copy(app, db, pid)
    db.detections.save(pid, [{'box': {'x': .1, 'y': .2, 'w': .2, 'h': .2}, 'confidence': .9, 'category': 'animal'}], detector_model='test')
    db.commit()
    monkeypatch.setattr(media, '_focus_mask_bytes', lambda *args: b'mask-not-rendered')
    original = media._focus_source_image
    def changed(*args):
        result = original(*args)
        db.conn.execute('UPDATE detections SET box_x=.6 WHERE photo_id=?', (pid,))
        db.commit()
        return result
    monkeypatch.setattr(media, '_focus_source_image', changed)
    response = app.test_client().get(f'/photos/{pid}/focus-crop{query}')
    assert response.status_code == 404
    assert 'changed while decoding' in response.get_json()['error']


def test_native_body_window_can_omit_head_and_manual_head_view_preserves_photo(app_and_db):
    app, db = app_and_db
    pid = db.photos.list_page()[0]['id']
    path = _working_copy(app, db, pid, size=(2400, 1600))
    image = Image.new('RGB', (2400, 1600), 'blue')
    image.paste('red', (350, 250, 550, 450))  # Head is far from the body box center.
    image.save(path, quality=95)
    db.detections.save(pid, [
        {'box': {'x': .1, 'y': .1, 'w': .6, 'h': .8}, 'confidence': .9, 'category': 'animal'},
        {'box': {'x': .8, 'y': .3, 'w': .1, 'h': .2}, 'confidence': .7, 'category': 'animal'},
    ], detector_model='test')
    db.commit()
    before = dict(db.photos.get(pid))
    client = app.test_client()
    body = client.get(f'/photos/{pid}/focus-crop?size=512&source=working')
    assert body.status_code == 200
    assert body.headers['X-Vireo-Focus-Basis'] == 'subject'
    assert body.headers['X-Vireo-Focus-Eye-Status'] == 'unbound'
    head = client.get(f'/photos/{pid}/focus-crop?size=512&source=working&center=.1875,.21875')
    assert head.status_code == 200
    for response, expected in ((body, 'blue'), (head, 'red')):
        crop = Image.open(io.BytesIO(response.data))
        assert crop.size == (512, 512)
        red, _, blue = crop.getpixel((256, 256))
        assert (red > 200 and blue < 40) if expected == 'red' else (blue > 200 and red < 40)
    after = dict(db.photos.get(pid))
    assert (after['flag'], after['rating']) == (before['flag'], before['rating'])
    assert db.subjects.choice(pid) is None


@pytest.mark.parametrize('basis', ['frame', 'Frame', ' frame ', ' FRAME '])
@pytest.mark.parametrize('stale_mask', [False, True])
def test_frame_basis_normalization_never_revalidates_unused_subjects(app_and_db, basis, stale_mask):
    app, db = app_and_db
    pid = db.photos.list_page()[0]['id']
    _working_copy(app, db, pid)
    db.detections.save(pid, [{'box': {'x': .1, 'y': .2, 'w': .2, 'h': .2},
                              'confidence': .9, 'category': 'animal'}], detector_model='test')
    db.commit()
    if stale_mask:
        db.conn.execute('UPDATE photos SET mask_path=? WHERE id=?', ('stale-mask.png', pid))
    db.commit()
    client = app.test_client()
    response = client.get(f'/photos/{pid}/focus-crop', query_string={'basis': basis, 'size': 128})
    assert response.status_code == 200
    assert response.headers['X-Vireo-Focus-Basis'] == 'frame'
    assert response.headers['X-Vireo-Focus-Center'] == '0.5000,0.5000'
    subject = client.get(f'/photos/{pid}/focus-crop', query_string={'basis': ' Subject '})
    assert subject.status_code == (404 if stale_mask else 200)


def _box(x, y, w, h):
    return dict(box_x=x, box_y=y, box_w=w, box_h=h)


def test_window_clips_subject_compares_the_box_with_the_window_in_raster_pixels():
    from focus_crop import window_clips_subject
    assert window_clips_subject((0, 0, 512, 512), (5000, 3000), _box(.01, .01, .05, .05)) is False
    # A 0.4-wide box centered in a 512 window on a 5000px raster spans 2000px.
    assert window_clips_subject((2244, 1244, 2756, 1756), (5000, 3000), _box(.3, .3, .4, .4)) is True
    assert window_clips_subject((0, 0, 512, 512), (5000, 3000), _box(0, 0, 0, .1)) is None


def test_focus_crop_reports_when_the_window_cuts_off_part_of_the_subject(app_and_db):
    app, db = app_and_db
    pid = db.photos.list_page()[0]['id']
    _working_copy(app, db, pid)
    db.detections.save(pid, [{'box': {'x': .2, 'y': .1, 'w': .6, 'h': .8}, 'confidence': .9, 'category': 'animal'}],
                       detector_model='test')
    db.commit()
    client = app.test_client()
    clipped = client.get(f'/photos/{pid}/focus-crop?size=512')
    assert clipped.headers['X-Vireo-Focus-Basis'] == 'subject'
    assert clipped.headers['X-Vireo-Focus-Subject-Clipped'] == '1'
    db.conn.execute('DELETE FROM detections WHERE photo_id=?', (pid,))
    db.detections.save(pid, [{'box': {'x': .45, 'y': .45, 'w': .1, 'h': .1}, 'confidence': .9, 'category': 'animal'}],
                       detector_model='test')
    db.commit()
    assert client.get(f'/photos/{pid}/focus-crop?size=512').headers['X-Vireo-Focus-Subject-Clipped'] == '0'
    db.conn.execute('DELETE FROM detections WHERE photo_id=?', (pid,))
    db.commit()
    assert client.get(f'/photos/{pid}/focus-crop?size=512').headers['X-Vireo-Focus-Subject-Clipped'] == 'unknown'


@pytest.mark.parametrize('change', ['clear', 'replace'])
@pytest.mark.parametrize('center', ['', '&center=.52,.35'])
def test_mask_changed_during_decode_never_serves_captured_bytes(app_and_db, monkeypatch, change, center):
    from pathlib import Path

    import web.media_crops as media
    app, db = app_and_db
    pid = db.photos.list_page()[0]['id']
    _working_copy(app, db, pid, color=(200, 200, 200))
    masks = Path(app.config['DB_PATH']).parent / 'masks'
    masks.mkdir(exist_ok=True)
    original_mask = masks / f'{pid}.original.png'
    replacement = masks / f'{pid}.replacement.png'
    Image.new('L', (1024, 683), 255).save(original_mask)
    new_mask = Image.new('L', (1024, 683), 0)
    new_mask.paste(255, (0, 0, 512, 683))
    new_mask.save(replacement)
    box = {'x': .4, 'y': .4, 'w': .2, 'h': .2}
    db.detections.save(pid, [{'box': box, 'confidence': .9, 'category': 'animal'}], detector_model='test')
    for variant, path in [('original', original_mask), ('replacement', replacement)]:
        db.masks_features.upsert_mask(pid, variant, str(path), 'test', tuple(box.values()))
    db.conn.execute('UPDATE photos SET mask_path=?, active_mask_variant=? WHERE id=?',
                    (str(original_mask), 'original', pid))
    db.commit()
    decode = media._focus_source_image
    def change_mask(*args):
        result = decode(*args)
        path, variant = (None, None) if change == 'clear' else (str(replacement), 'replacement')
        db.conn.execute('UPDATE photos SET mask_path=?, active_mask_variant=? WHERE id=?', (path, variant, pid))
        db.commit()
        return result
    monkeypatch.setattr(media, '_focus_source_image', change_mask)
    response = app.test_client().get(f'/photos/{pid}/focus-crop?size=256&mask=1{center}')
    if change == 'clear':
        assert response.status_code == 404
        assert 'mask is unavailable' in response.get_json()['error']
    else:
        assert response.status_code == 200
        assert response.headers['X-Vireo-Focus-Mask'] == '1'
        crop = Image.open(io.BytesIO(response.data))
        assert crop.getpixel((10, 128))[0] > 180
        assert crop.getpixel((245, 128))[0] < 110


@pytest.mark.parametrize('center', ['', '&center=.52,.35'])
@pytest.mark.parametrize('boundary', ['before_snapshot', 'after_snapshot'])
def test_mask_owner_changed_after_source_validation_stays_bound(app_and_db, monkeypatch, center, boundary):
    from pathlib import Path

    import web.media_crops as media
    app, db = app_and_db
    pid = db.photos.list_page()[0]['id']
    _working_copy(app, db, pid, color=(200, 200, 200))
    masks = Path(app.config['DB_PATH']).parent / 'masks'
    masks.mkdir(exist_ok=True)
    boxes = [{'x': .1, 'y': .2, 'w': .2, 'h': .2}, {'x': .6, 'y': .2, 'w': .2, 'h': .2}]
    db.detections.save(pid, [{'box': box, 'confidence': .9, 'category': 'animal'} for box in boxes],
                       detector_model='test')
    for variant, box in zip(['original', 'replacement'], boxes, strict=True):
        path = masks / f'{pid}.{variant}.png'
        Image.new('L', (1024, 683), 255 if variant == 'original' else 0).save(path)
        db.masks_features.upsert_mask(pid, variant, str(path), 'test', tuple(box.values()))
    db.conn.execute('UPDATE photos SET mask_path=?, active_mask_variant=? WHERE id=?',
                    (str(masks / f'{pid}.original.png'), 'original', pid))
    db.commit()
    def replace_mask():
        db.conn.execute('UPDATE photos SET mask_path=?, active_mask_variant=? WHERE id=?',
                        (str(masks / f'{pid}.replacement.png'), 'replacement', pid))
        db.commit()
    if boundary == 'before_snapshot':
        validate = media._validated_focus_source
        def replace_after_validation(*args):
            result = validate(*args)
            replace_mask()
            return result
        monkeypatch.setattr(media, '_validated_focus_source', replace_after_validation)
    else:
        repository = type(db.masks_features)
        capture = repository.active_prompt_detection
        def replace_after_snapshot(self, photo_id, **kwargs):
            record = capture(self, photo_id, **kwargs)
            if kwargs.get('include_mask_path'):
                replace_mask()
            return record
        monkeypatch.setattr(repository, 'active_prompt_detection', replace_after_snapshot)
    response = app.test_client().get(f'/photos/{pid}/focus-crop?size=256&mask=1{center}')
    if boundary == 'before_snapshot':
        assert response.status_code == 404
        assert 'Subject association changed' in response.get_json()['error']
    else:
        assert response.status_code == 200
        assert response.headers['X-Vireo-Focus-Subject-Box'] == '0.1,0.2,0.2,0.2'
        assert response.headers['X-Vireo-Focus-Mask'] == '1'
        # The captured original path still belongs to the subject in the headers.
        crop = Image.open(io.BytesIO(response.data))
        assert crop.getpixel((128, 128))[0] > 180


@pytest.mark.parametrize("eye,bill,crown", [
    ((.61, .44), (.67, .42), (.59, .39)),   # upright
    ((.53, .41), (.49, .48), (.54, .39)),   # bowed
    ((.40, .57), (.34, .52), (.41, .54)),   # banking left
    ((.045, .30), (.002, .31), (.05, .28)),  # bill at the source edge
])
def test_head_window_contains_visible_landmarks_at_native_scale(eye, bill, crown):
    from focus_crop import focus_headers, focus_window, head_focus_point

    raster = (5408, 3608)
    features = dict(eye_status="measured", eye_x=eye[0], eye_y=eye[1],
                    head_landmarks={"bill": bill, "crown": crown})
    box = _box(0, .2, .8, .6)
    center, basis = head_focus_point(features, box, raster, 512)
    assert basis == "head"
    assert head_focus_point(features, box, raster, 512, prefer_eye=True) == (eye, "eye")
    window, _ = focus_window(raster, center, 512)
    l, t, r, b = window
    assert r - l == b - t == 512
    for x, y in (bill, crown, eye):
        assert l <= x * raster[0] < r and t <= y * raster[1] < b
    headers = focus_headers(basis, center, window, raster, "original", False, subject=box)
    assert headers["X-Vireo-Focus-Subject-Clipped"] == "1"
    assert headers["X-Vireo-Focus-Source-Edges"] == ("left" if bill[0] < .01 else "none")


def test_hidden_head_requires_corroborating_evidence_without_an_eye():
    from focus_crop import head_focus_point

    features = dict(eye_status="not_located", eye_x=.2, eye_y=.3,
                    head_landmarks={"bill": [.2, .3], "crown": [.25, .28], "nape": [.99, .7]})
    box = _box(.1, .2, .4, .4)
    assert head_focus_point(features, box, (900, 600), 512) == (None, "subject")
    features["head_landmarks"]["nape"] = [.27, .32]
    assert head_focus_point(features, box, (900, 600), 512)[1] == "head"


@pytest.mark.parametrize(("confidence", "width", "expected"), [
    (None, None, "autofocus"), (.31, .25, "autofocus"), (.92, .95, "autofocus"), (.92, .25, "subject"),
])
def test_camera_focus_for_uncertain_boxes_only(app_and_db, confidence, width, expected):
    from test_one_primary_subject import _af_metadata

    app, db = app_and_db
    pid = db.photos.list_page()[0]["id"]
    _working_copy(app, db, pid)
    db.conn.execute("UPDATE photos SET exif_data=? WHERE id=?", (_af_metadata(750, 250), pid))
    if confidence is not None:
        (did,) = db.detections.save(
            pid, [{"box": dict(x=.02, y=.02, w=width, h=width), "confidence": confidence, "category": "animal"}],
            detector_model="megadetector-v6",
        )
    db.commit()
    client = app.test_client()
    url = f"/photos/{pid}/focus-crop?size=128&source=working"
    for suffix in ("", "&basis=auto"):
        response = client.get(url + suffix)
        assert response.status_code == 200
        assert response.headers["X-Vireo-Focus-Basis"] == expected
        if expected == "autofocus":
            assert response.data == client.get(url + "&center=.75,.25").data
            assert "X-Vireo-Focus-Detection-Id" not in response.headers
            assert response.headers["X-Vireo-Focus-Eye-Status"] == "unbound"
    default = client.get(f"/photos/{pid}/focus-crop?source=working")
    side = 1024 if expected == "autofocus" else 512
    assert Image.open(io.BytesIO(default.data)).size == (side, side)
    assert client.get(url + "&basis=frame").headers["X-Vireo-Focus-Basis"] == "frame"
    assert client.get(url + "&basis=autofocus").headers["X-Vireo-Focus-Basis"] == "autofocus"
    assert client.get(url + "&basis=autofocus&mask=1").status_code == 400
    if confidence is not None:
        assert client.get(url + "&basis=subject").headers["X-Vireo-Focus-Basis"] == "subject"
        assert client.get(url + f"&basis=head&detection_id={did}").headers["X-Vireo-Focus-Basis"] == "subject"
        db.subjects.set_choice(pid, did)
        db.commit()
        assert client.get(url).headers["X-Vireo-Focus-Basis"] == "subject"


def test_camera_focus_needs_metadata_and_matching_raster(app_and_db):
    from test_one_primary_subject import _af_metadata

    app, db = app_and_db
    pid = db.photos.list_page()[0]["id"]
    _working_copy(app, db, pid)
    client = app.test_client()
    url = f"/photos/{pid}/focus-crop?source=working&basis=autofocus"
    assert client.get(url).status_code == 404
    db.conn.execute("UPDATE photos SET exif_data=?, width=900, height=300 WHERE id=?", (_af_metadata(750, 250), pid))
    db.commit()
    assert "geometry" in client.get(url).get_json()["error"]
