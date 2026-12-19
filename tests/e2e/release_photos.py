"""Explicit release-only suite. Uses the bundled decoder and public Nikon files."""
import json
import shutil
import subprocess
from pathlib import Path

import pytest
import rawpy
from PIL import Image
from thumbnail_repair import replace_stand_in_thumbnails
from thumbnails import is_stand_in_thumbnail

from e2e.photo_quality import REFERENCES, REPORT, capture, check_views, compare, feature, rendered
from scripts.check_nikon_raw import SAMPLES, download_sample
from vireo.tests.wait import wait_for_job_via_client

pytestmark = pytest.mark.parametrize("live_server", ["empty"], indirect=True)


def job(client, name, **body):
    response = client.post(f"/api/jobs/{name}", json=body)
    assert response.status_code == 200, response.get_json()
    state = wait_for_job_via_client(client, response.get_json()["job_id"], timeout=120)
    assert state["status"] == "completed", state
    assert not state.get("errors"), state
    return state["result"]


def stage(tmp_path, name, *, pair=False):
    card = tmp_path / "card"
    card.mkdir()
    sample = next(item for item in SAMPLES if item[0] == name)
    source = download_sample(REPORT.parent / "nikon-raw-samples", *sample)
    raw_path = Path(shutil.copyfile(source, card / source.name))
    with rawpy.imread(str(raw_path)) as raw:
        # Exercise sensor unpacking even when Vireo can use the embedded JPEG.
        assert raw.raw_image_visible.shape == (5520, 8280)
        if pair:
            raw_path.with_suffix(".jpg").write_bytes(raw.extract_thumb().data)
    if pair:
        # The embedded JPEG lacks capture time. A standalone companion needs
        # the RAW's timestamp or the scanner sees a different exposure.
        subprocess.run([
            "exiftool", "-overwrite_original", "-TagsFromFile", str(raw_path),
            "-DateTimeOriginal", "-Make", "-Model", str(raw_path.with_suffix(".jpg")),
        ], check=True)
    return raw_path


def test_import_process_and_reconnect(live_server, page, tmp_path):
    source = stage(tmp_path, "z8-lossless")
    reference = Image.open(REFERENCES / "z8-lossless.jpg")
    db = live_server["db"]
    app = live_server["app"]
    client = app.test_client()
    job(client, "import-in-place", sources=[str(source.parent)], after_import=None)
    row, = db.conn.execute("SELECT * FROM photos")
    pid = row["id"]
    working = tmp_path / row["working_copy_path"]
    assert working.is_file()
    thumbs = Path(app.config["THUMB_CACHE_DIR"])
    thumb = thumbs / f"{pid}.jpg"
    check_views(client, pid, reference, REPORT / "import")
    thumb.unlink()
    # Process must create its own preview, even after we viewed the import.
    preview = tmp_path / "previews" / f"{pid}_1920.jpg"
    preview.unlink(missing_ok=True)
    db.caches.preview_delete(pid, 1920)
    db.conn.execute("UPDATE photos SET thumb_path=NULL WHERE id=?", (pid,))
    collection = db.collections.add("Camera photos", json.dumps([]))
    db.commit()
    result = job(client, "pipeline", collection_id=collection, skip_classify=True,
                 skip_extract_masks=True, skip_regroup=True, preview_max_size=1920)
    assert result["stages"]["thumbnails"]["generated"] == 1, result
    assert result["stages"]["previews"]["generated"] == 1, result
    compare(reference, Image.open(preview), "Process preview")
    compare(reference, Image.open(thumb), "Process cache")
    feature(db, pid, "Red-tailed Hawk")
    capture(page, live_server, pid, reference, REPORT / "process")
    thumb.unlink()
    offline = source.rename(source.with_suffix(".offline"))
    path = f"/thumbnails/{pid}.jpg"
    fallback = rendered(client, path)
    assert is_stand_in_thumbnail(thumb)
    compare(Image.open(working), fallback, "offline")
    fallback.save(REPORT / "process/offline.jpg")
    offline.rename(source)
    compare(fallback, rendered(client, path), "cached stand-in")
    repair = replace_stand_in_thumbnails(db, str(thumbs), str(tmp_path), size=400, quality=85)
    assert repair["replaced"] == 1, repair
    restored = rendered(client, path)
    restored.save(REPORT / "process/restored.jpg", quality=92)
    compare(reference, restored, "reconnected")


def test_scan_pair(live_server, page, tmp_path):
    source = stage(tmp_path, "z9-he", pair=True)
    reference = Image.open(REFERENCES / "z9-he.jpg")
    db = live_server["db"]
    app = live_server["app"]
    client = app.test_client()
    result = job(client, "scan", root=str(source.parent))
    assert result["thumbnails"]["generated"] == 1, result
    row, = db.conn.execute("SELECT * FROM photos")
    assert row["filename"] == source.name and row["companion_path"]
    pid = row["id"]
    compare(reference, Image.open(Path(app.config["THUMB_CACHE_DIR"]) / f"{pid}.jpg"), "scan cache")
    check_views(client, pid, reference, REPORT / "pair")
    feature(db, pid, "American Robin")
    capture(page, live_server, pid, reference, REPORT / "pair")
