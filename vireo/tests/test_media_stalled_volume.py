"""Media routes answer at once when the original's volume is connected but not answering.

A route that has no cached answer would next read the photo's folder, and
each ``stat`` or read on a stalled network volume holds the request thread
for the filesystem's timeout. The routes answer 503 with ``Retry-After``
there, and still serve what they hold locally.
"""

import os
import sys

import image_loader
import pytest
import volume_reachability
from PIL import Image
from services import photo_ingest, workspace_folders

pytestmark = pytest.mark.skipif(
    sys.platform == "win32",
    reason="Windows exposes no mount table here, so the gate never fires",
)

STALLED = "/Volumes/Stalled"
UNMOUNTED = "/Volumes/Away"
MESSAGE = (
    f"The volume {STALLED} is connected but not responding. "
    "Reconnect or eject it, then try again."
)


def _candidates(path):
    for root in (STALLED, UNMOUNTED):
        if isinstance(path, str) and (path == root or path.startswith(root + "/")):
            return [root], True
    return [], True


@pytest.fixture
def touched(monkeypatch):
    """Filesystem calls and decodes that reached the stalled volume.

    ``STALLED`` is in the mount table and fails its probe; ``UNMOUNTED`` is
    not mounted, so its paths fail at once and the routes read them as usual.
    """
    monkeypatch.setattr(volume_reachability, "mount_root_candidates_checked", _candidates)
    monkeypatch.setattr(volume_reachability, "_system_mount_roots", lambda **kwargs: {STALLED})
    monkeypatch.setattr(
        volume_reachability, "_stall_probe",
        volume_reachability.VolumeReachability(probe=lambda root: False),
    )
    seen = []
    for name in ("isdir", "isfile", "exists", "getmtime", "getsize", "realpath"):
        real = getattr(os.path, name)

        def recording(path, *args, _real=real, _name=name, **kwargs):
            if str(path).startswith(STALLED):
                seen.append((_name, str(path)))
            return _real(path, *args, **kwargs)

        monkeypatch.setattr(os.path, name, recording)
    real_stat = os.stat

    def recording_stat(path, *args, **kwargs):
        if isinstance(path, str) and path.startswith(STALLED):
            seen.append(("stat", path))
        return real_stat(path, *args, **kwargs)

    monkeypatch.setattr(os, "stat", recording_stat)
    real_load = image_loader.load_image

    def recording_load(path, *args, **kwargs):
        if str(path).startswith(STALLED):
            seen.append(("load_image", str(path)))
        return real_load(path, *args, **kwargs)

    monkeypatch.setattr(image_loader, "load_image", recording_load)
    return seen


def _photo(db, root=STALLED, filename="bird.jpg"):
    folder_id = workspace_folders.add_folder(db, f"{root}/Raw", name="Raw")
    photo_id = photo_ingest.add_photo(
        db, folder_id=folder_id, filename=filename, extension=os.path.splitext(filename)[1],
        file_size=1000, file_mtime=1.0, timestamp="2026-12-06T10:00:00",
    )
    db.commit()
    return photo_id


def _assert_not_responding(response):
    assert response.status_code == 503, response.get_data(as_text=True)
    assert response.get_data(as_text=True) == MESSAGE
    assert response.headers["Retry-After"] == "10"
    assert response.headers["Cache-Control"] == "no-store"


@pytest.mark.parametrize("route", ["preview?size=1920", "full", "original", "crop", "focus-crop"])
def test_route_with_nothing_cached_answers_at_once(app_and_db, touched, route):
    app, db = app_and_db
    photo_id = _photo(db)
    _assert_not_responding(app.test_client().get(f"/photos/{photo_id}/{route}"))
    assert touched == []


def test_raw_focus_crop_answers_at_once(app_and_db, touched):
    app, db = app_and_db
    photo_id = _photo(db, filename="DSC_0001.NEF")
    client = app.test_client()
    _assert_not_responding(client.get(f"/photos/{photo_id}/focus-crop?size=512"))
    _assert_not_responding(client.get(f"/photos/{photo_id}/focus-crop?size=512&source=original&center=0.5,0.5"))
    assert touched == []


def test_cached_preview_is_still_served(app_and_db, touched):
    app, db = app_and_db
    photo_id = _photo(db)
    preview_dir = os.path.join(os.path.dirname(app.config["THUMB_CACHE_DIR"]), "previews")
    os.makedirs(preview_dir, exist_ok=True)
    cached = os.path.join(preview_dir, f"{photo_id}_1920.jpg")
    Image.new("RGB", (32, 32), "green").save(cached)
    db.caches.preview_insert(photo_id, 1920, os.path.getsize(cached))
    db.commit()

    response = app.test_client().get(f"/photos/{photo_id}/preview?size=1920")

    assert response.status_code == 200, response.get_data(as_text=True)
    assert response.mimetype == "image/jpeg"
    assert touched == []


def test_crop_is_cut_from_a_local_working_copy(app_and_db, touched):
    app, db = app_and_db
    photo_id = _photo(db)
    working_dir = os.path.join(os.path.dirname(app.config["THUMB_CACHE_DIR"]), "working")
    os.makedirs(working_dir, exist_ok=True)
    Image.new("RGB", (64, 64), "blue").save(os.path.join(working_dir, f"{photo_id}.jpg"))
    db.conn.execute(
        "UPDATE photos SET working_copy_path = ? WHERE id = ?", (f"working/{photo_id}.jpg", photo_id),
    )
    db.commit()

    response = app.test_client().get(f"/photos/{photo_id}/crop")

    assert response.status_code == 200, response.get_data(as_text=True)
    assert touched == []


def test_working_source_request_keeps_its_own_answer(app_and_db, touched):
    """``source=working`` never reads the original, so the stall is not its reason."""
    app, db = app_and_db
    photo_id = _photo(db)
    response = app.test_client().get(f"/photos/{photo_id}/focus-crop?size=512&source=working&center=0.5,0.5")
    assert response.status_code == 404, response.get_data(as_text=True)
    assert response.get_json()["error"] == "The working image is not available"


def test_working_source_head_focus_keeps_its_own_answer(app_and_db, touched, monkeypatch):
    """The default head-focus path does not probe the original for ``source=working`` either."""
    app, db = app_and_db
    photo_id = _photo(db)
    probed = []
    real = volume_reachability.stalled_mount_root

    def spy(path):
        probed.append(path)
        return real(path)

    monkeypatch.setattr(volume_reachability, "stalled_mount_root", spy)
    response = app.test_client().get(f"/photos/{photo_id}/focus-crop?size=512&source=working")
    assert response.status_code == 404, response.get_data(as_text=True)
    assert "Retry-After" not in response.headers
    assert probed == []
    assert touched == []


def _paired_photo(db):
    photo_id = _photo(db, filename="bird.NEF")
    db.conn.execute("UPDATE photos SET companion_path = ? WHERE id = ?", ("bird.jpg", photo_id))
    db.commit()
    return photo_id


@pytest.mark.parametrize("route", ["preview?size=1920&source=jpeg", "preview?size=1920&source=raw",
                                   "full?source=jpeg", "full?source=raw"])
def test_paired_source_answers_at_once(app_and_db, touched, route):
    app, db = app_and_db
    photo_id = _paired_photo(db)
    _assert_not_responding(app.test_client().get(f"/photos/{photo_id}/{route}"))
    assert touched == []


def test_paired_jpeg_is_rendered_from_its_offline_copy(app_and_db, touched):
    from app_paths import media_root

    app, db = app_and_db
    photo_id = _paired_photo(db)
    vireo_dir = media_root(app.config["THUMB_CACHE_DIR"])
    offline_dir = os.path.join(vireo_dir, "offline")
    os.makedirs(offline_dir, exist_ok=True)
    companion = os.path.join(offline_dir, f"{photo_id}.jpg")
    Image.new("RGB", (64, 48), "orange").save(companion)
    db.caches.offline_original_upsert(
        photo_id, None, None, f"offline/{photo_id}.jpg", os.path.getsize(companion),
        None, None, 1.0, "cached",
    )
    db.commit()

    response = app.test_client().get(f"/photos/{photo_id}/preview?size=1920&source=jpeg")

    assert response.status_code == 200, response.get_data(as_text=True)
    assert response.mimetype == "image/jpeg"
    assert touched == []


@pytest.mark.parametrize("route", ["preview?size=1920", "original", "crop", "focus-crop"])
def test_unmounted_volume_gets_the_routes_ordinary_answer(app_and_db, touched, route):
    app, db = app_and_db
    photo_id = _photo(db, root=UNMOUNTED)
    response = app.test_client().get(f"/photos/{photo_id}/{route}")
    assert response.status_code != 503, response.get_data(as_text=True)
    assert "Retry-After" not in response.headers


@pytest.mark.parametrize("source", ["auto", "working"])
def test_default_focus_and_overlay_use_local_evidence_on_stalled_volume(app_and_db, touched, source):
    from test_eye_focus_evidence import _subject_with_mask

    app, db = app_and_db
    pid = _photo(db)
    working_dir = os.path.join(os.path.dirname(app.config["THUMB_CACHE_DIR"]), "working")
    os.makedirs(working_dir, exist_ok=True)
    Image.new("RGB", (900, 600), "blue").save(os.path.join(working_dir, f"{pid}.jpg"))
    db.conn.execute("UPDATE photos SET working_copy_path=?, width=900, height=600 WHERE id=?",
                    (f"working/{pid}.jpg", pid))
    _subject_with_mask(app, db, pid, {"x": .4, "y": .1, "w": .2, "h": .8}, (410, 68, 614, 615))
    client = app.test_client()
    url = f"/photos/{pid}/focus-crop?size=256&source={source}"
    overlay = client.get(url + "&mask=1")
    plain = client.get(url)
    assert overlay.status_code == plain.status_code == 200
    assert overlay.headers["X-Vireo-Focus-Source"] == "working_copy"
    assert overlay.headers["X-Vireo-Focus-Window"] == plain.headers["X-Vireo-Focus-Window"]
    assert touched == []


def test_stalled_mask_request_does_not_substitute_a_working_copy_for_pinned_evidence(app_and_db, touched):
    app, db = app_and_db
    pid = _photo(db)
    url = f"/photos/{pid}/focus-crop?mask=1"
    client = app.test_client()
    _assert_not_responding(client.get(url + "&source=original"))
    _assert_not_responding(client.get(url + "&analysis_key=pinned&mask_digest=exact&detection_id=7"))
    assert touched == []
