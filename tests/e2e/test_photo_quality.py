"""PR gate. Only the camera hardware/decoder boundary is simulated for RAW."""
from contextlib import nullcontext
from io import BytesIO
from types import SimpleNamespace

import pytest
import rawpy
from PIL import Image, ImageEnhance, ImageOps
from playwright.sync_api import expect
from services import photo_ingest, workspace_folders
from thumbnails import generate_all

from e2e.photo_quality import REFERENCES, REPORT, capture, check_views, compare, feature

pytestmark = pytest.mark.parametrize("live_server", ["empty"], indirect=True)


def test_camera_photo_in_browse_highlights_and_lightbox(live_server, page, tmp_path, monkeypatch):
    db = live_server["db"]
    app = live_server["app"]
    camera = REFERENCES / "z8-lossless.jpg"
    reference = Image.open(camera)
    folder = workspace_folders.add_folder(db, str(tmp_path))
    source = tmp_path / "park.NEF"
    source.write_bytes(b"synthetic camera")
    pid = photo_ingest.add_photo(
        db, folder, source.name, ".nef", source.stat().st_size, source.stat().st_mtime,
        width=1200, height=800,
    )
    working = tmp_path / "working" / f"{pid}.jpg"
    working.parent.mkdir(exist_ok=True)
    ImageEnhance.Brightness(reference).enhance(0.33).save(working)
    db.conn.execute("UPDATE photos SET working_copy_path=? WHERE id=?", (f"working/{pid}.jpg", pid))
    feature(db, pid, "Red-tailed Hawk")
    embedded = SimpleNamespace(format=rawpy.ThumbFormat.JPEG, data=camera.read_bytes())
    raw = SimpleNamespace(sizes=SimpleNamespace(width=1200, height=800, flip=0),
                          extract_thumb=lambda: embedded)
    monkeypatch.setattr(rawpy, "imread", lambda path: nullcontext(raw))
    # Inspect the batch output before any on-demand request can replace it.
    thumbs = tmp_path / "thumbs"
    result = generate_all(db, str(thumbs), vireo_dir=str(tmp_path))
    assert result["generated"] == 1, result
    thumb = thumbs / f"{pid}.jpg"
    with Image.open(thumb) as image:
        compare(reference, image, "batch thumbnail")
    thumb.unlink()
    folder = REPORT / "camera"
    check_views(app.test_client(), pid, reference, folder)
    capture(page, live_server, pid, reference, folder, baseline=True)


def test_orientation_and_crop(live_server, tmp_path):
    db = live_server["db"]
    folder = workspace_folders.add_folder(db, str(tmp_path))
    source = tmp_path / "city.jpg"
    reference = Image.open(REFERENCES / "z9-he.jpg")
    exif = Image.Exif()
    exif[274] = 6
    reference.save(source, quality=96, exif=exif)
    pid = photo_ingest.add_photo(
        db, folder, source.name, ".jpg", source.stat().st_size, source.stat().st_mtime,
        width=800, height=1200,
    )
    db.commit()
    client = live_server["app"].test_client()
    upright = reference.transpose(Image.Transpose.ROTATE_270)
    check_views(client, pid, upright, REPORT / "portrait")
    response = client.put(f"/api/photos/{pid}/edit-recipe", json={
        "recipe": {"crop": {"x": 0.25, "y": 0, "w": 0.75, "h": 0.5}},
    })
    assert response.status_code == 200, response.get_json()
    check_views(client, pid, upright.crop((200, 0, 800, 600)), REPORT / "crop")


def test_mixed_browse_grid(live_server, page, tmp_path):
    """Bright backgrounds, backlit birds and naturally dark shadows coexist."""
    db = live_server["db"]
    photos = tmp_path / "photos"
    photos.mkdir()
    folder = workspace_folders.add_folder(db, str(photos))
    birds = REFERENCES.parents[2] / "website/public/images/field"
    samples = {
        "shadow": Image.open(REFERENCES / "z9-he.jpg").crop((900, 200, 1200, 400)),
        "eagle": Image.open(birds / "eagle.webp"),
        "robin": Image.open(birds / "robin.webp"),
    }
    for day, (name, image) in enumerate(samples.items(), 1):
        source = photos / f"{name}.jpg"
        image.convert("RGB").save(source, quality=96)
        photo_ingest.add_photo(
            db, folder, source.name, ".jpg", source.stat().st_size, source.stat().st_mtime,
            timestamp=f"2025-04-0{day}T12:00:00", width=image.width, height=image.height,
        )
    db.commit()
    output = REPORT / "wildlife"
    output.mkdir(parents=True, exist_ok=True)
    page.set_viewport_size({"width": 1440, "height": 960})
    page.goto(live_server["url"] + "/browse")
    expect(page.locator(".grid-card")).to_have_count(len(samples))
    for name, image in samples.items():
        photo = page.locator(f'.grid-card[data-filename="{name}.jpg"] img').first
        expect(photo).not_to_have_js_property("naturalWidth", 0)
        expect(photo).to_be_in_viewport(ratio=0.95)
        data = photo.screenshot(path=output / f"{name}.png", animations="disabled")
        # These cards intentionally center-crop to 3:2, even for a 4:3 source.
        reference = ImageOps.fit(image, (300, 200))
        reference.save(output / f"{name}-reference.png")
        compare(reference, Image.open(BytesIO(data)), name, screen=True)
    page.screenshot(path=output / "browse.png", animations="disabled")
