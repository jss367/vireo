import json
import os
import threading

import pytest
from PIL import Image
from services import keyword_tagging, photo_ingest, workspace_folders
from testing.waits import synchronization_timeout
from wait import wait_for_job_via_client


def _seed_publish_app(tmp_path, monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path))
    import config as cfg
    import models
    from app import create_app
    from db import Database

    monkeypatch.setattr(cfg, "CONFIG_PATH", str(tmp_path / "config.json"))
    monkeypatch.setattr(
        models, "DEFAULT_MODELS_DIR", str(tmp_path / "vireo-models"),
    )
    monkeypatch.setattr(models, "CONFIG_PATH", str(tmp_path / "models.json"))

    photos_dir = tmp_path / "photos"
    photos_dir.mkdir()
    Image.new("RGB", (1200, 800), (180, 30, 40)).save(photos_dir / "cardinal.jpg")
    Image.new("RGB", (900, 900), (90, 120, 40)).save(photos_dir / "sparrow.jpg")
    Image.new("RGB", (1000, 700), (40, 80, 150)).save(photos_dir / "mystery.jpg")

    vireo_dir = tmp_path / "vireo"
    thumb_dir = vireo_dir / "thumbs"
    thumb_dir.mkdir(parents=True)
    db_path = str(vireo_dir / "vireo.db")

    db = Database(db_path)
    ws_id = db.catalog_key
    db.commit()
    db.verify_catalog_key(ws_id)
    fid = workspace_folders.add_folder(db, str(photos_dir), name="photos")

    p1 = photo_ingest.add_photo(
        db, folder_id=fid,
        filename="cardinal.jpg",
        extension=".jpg",
        file_size=1000,
        file_mtime=1.0,
        timestamp="2024-01-15T10:00:00",
        width=1200,
        height=800,
    )
    p2 = photo_ingest.add_photo(
        db, folder_id=fid,
        filename="sparrow.jpg",
        extension=".jpg",
        file_size=1000,
        file_mtime=2.0,
        timestamp="2024-02-01T10:00:00",
        width=900,
        height=900,
    )
    p3 = photo_ingest.add_photo(
        db, folder_id=fid,
        filename="mystery.jpg",
        extension=".jpg",
        file_size=1000,
        file_mtime=3.0,
        timestamp="2024-03-01T10:00:00",
        width=1000,
        height=700,
    )
    db.conn.execute("UPDATE photos SET quality_score = 0.9 WHERE id = ?", (p1,))
    db.conn.execute("UPDATE photos SET quality_score = 0.7 WHERE id = ?", (p2,))
    db.conn.execute("UPDATE photos SET quality_score = 0.8 WHERE id = ?", (p3,))
    db.conn.execute("UPDATE photos SET mask_path = ? WHERE id = ?", ("masks/cardinal.png", p1))
    db.conn.execute("UPDATE photos SET mask_path = ? WHERE id = ?", ("masks/mystery.png", p3))

    cardinal = db.keywords.add("Northern Cardinal", is_species=True)
    sparrow = db.keywords.add("House Sparrow", is_species=True)
    backyard = db.keywords.add("Backyard", kw_type="location")
    keyword_tagging.tag_photo(db, p1, cardinal)
    keyword_tagging.tag_photo(db, p1, backyard)
    keyword_tagging.tag_photo(db, p2, sparrow)
    db.commit()
    db.conn.commit()

    app = create_app(db_path=db_path, thumb_cache_dir=str(thumb_dir))
    return app, db, {"photos_dir": photos_dir, "vireo_dir": vireo_dir, "p1": p1}


def test_publish_site_job_writes_life_list_highlights_and_images(tmp_path, monkeypatch):
    app, db, _meta = _seed_publish_app(tmp_path, monkeypatch)
    client = app.test_client()
    dest = tmp_path / "published"

    resp = client.post("/api/jobs/publish-site", json={
        "destination": str(dest),
        "include_highlights": True,
        "photos_per_species": 2,
        "limit_per_bucket": 2,
        "max_size": 512,
    })
    assert resp.status_code == 200

    job = wait_for_job_via_client(client, resp.get_json()["job_id"])
    assert job["status"] == "completed"
    assert job["result"]["exported_images"] == 3
    assert job["result"]["errors"] == []

    site = json.loads((dest / "data" / "site.json").read_text())
    life = json.loads((dest / "data" / "life-list.json").read_text())
    highlights = json.loads((dest / "data" / "highlights.json").read_text())

    assert site["schema_version"] == 1
    assert site["counts"]["life_list_species"] == 2
    assert life["meta"]["species_count"] == 2
    assert "folders" not in highlights
    cardinal = next(e for e in life["species"] if e["species"] == "Northern Cardinal")
    assert cardinal["locations"] == []
    assert cardinal["best"]["image"].startswith("images/photos/")
    assert (dest / cardinal["best"]["image"]).exists()
    assert [b["species"] for b in highlights["buckets"]] == [
        "Northern Cardinal",
        "House Sparrow",
    ]
    published_photos = [p for b in highlights["buckets"] for p in b["photos"]]
    published_photos += highlights["unidentified"]["photos"]
    for photo in published_photos:
        for private in ("mask_path", "folder_path", "folder_name"):
            assert private not in photo
    assert str(_meta["photos_dir"]) not in (dest / "data" / "highlights.json").read_text()
    cardinal_photo = highlights["buckets"][0]["photos"][0]
    # Location keywords stay private unless include_locations is set.
    assert cardinal_photo["keyword_names"] == "Northern Cardinal"
    unidentified = highlights["unidentified"]["photos"][0]
    assert unidentified["image"].startswith("images/photos/unidentified-")
    assert (dest / unidentified["image"]).exists()

    db.close()


def test_excluding_a_species_filters_both_website_lists_before_rendering(tmp_path, monkeypatch):
    app, db, _ = _seed_publish_app(tmp_path, monkeypatch)
    client = app.test_client()
    response = client.post("/api/representatives/exclusion", json={"species": "House Sparrow", "exclude": True})
    assert response.status_code == 200
    dest = tmp_path / "published"
    response = client.post("/api/jobs/publish-site", json={
        "destination": str(dest), "include_highlights": True, "max_size": 512,
    })
    job = wait_for_job_via_client(client, response.get_json()["job_id"])
    assert job["status"] == "completed"
    assert job["result"]["exported_images"] == 2
    life = json.loads((dest / "data" / "life-list.json").read_text())
    assert life["meta"]["publication_preferences_applied"] is True
    assert [row["species"] for row in life["species"]] == ["Northern Cardinal"]
    assert "House Sparrow" not in (dest / "data" / "highlights.json").read_text()
    db.close()


def test_publish_site_defaults_to_one_life_list_photo_and_no_highlights(
    tmp_path, monkeypatch,
):
    app, db, _meta = _seed_publish_app(tmp_path, monkeypatch)
    client = app.test_client()
    dest = tmp_path / "published"

    resp = client.post("/api/jobs/publish-site", json={
        "destination": str(dest),
    })
    assert resp.status_code == 200

    job = wait_for_job_via_client(client, resp.get_json()["job_id"])
    assert job["status"] == "completed"
    assert job["config"]["include_life_list"] is True
    assert job["config"]["photos_per_species"] == 1
    assert job["config"]["include_highlights"] is False
    assert job["result"]["exported_images"] == 2

    life = json.loads((dest / "data" / "life-list.json").read_text())
    highlights = json.loads((dest / "data" / "highlights.json").read_text())
    assert life["meta"]["species_count"] == 2
    assert all(len(entry["photos"]) == 1 for entry in life["species"])
    assert highlights["buckets"] == []
    assert highlights["unidentified"]["photos"] == []

    db.close()


def test_website_destination_recovers_history_and_respects_workspace_and_clear(app_and_db, tmp_path):
    app, db = app_and_db
    client = app.test_client()
    url = "/api/website/destination"
    ws = db.catalog_key
    db.catalog_settings.update(ws, ui_state={"last_path": "/browse"})
    previous = str(tmp_path / "Previous")
    for job, workspace, kind, config in [
        ("old", ws, "publish-site", json.dumps({"destination": previous})),
        ("export", ws, "export-site", json.dumps({"destination": str(tmp_path / "All")})),
        ("broken", ws, "publish-site", "{"),
    ]:
        db.conn.execute(
            "INSERT INTO job_history (id, workspace_id, type, status, config) VALUES (?, ?, ?, 'failed', ?)",
            (job, workspace, kind, config),
        )
    db.commit()
    assert client.get(url).json == {"workspace_id": ws, "destination": previous}
    assert client.put(url, json={"workspace_id": ws, "destination": "relative"}).status_code == 400
    new = {"workspace_id": ws, "destination": str(tmp_path / "New")}
    assert client.put(url, json=new).status_code == 200
    assert client.get(url).json == new
    assert json.loads(db.catalog_settings.get(ws)["ui_state"])["last_path"] == "/browse"
    assert client.put(url, json={**new, "workspace_id": ws + 1}).status_code == 409
    assert client.put(url, json={"workspace_id": ws, "destination": ""}).status_code == 200
    assert client.get(url).json["destination"] == ""


def test_publish_site_preflight_reports_exact_unique_photo_count(
    tmp_path, monkeypatch,
):
    app, db, _meta = _seed_publish_app(tmp_path, monkeypatch)
    client = app.test_client()

    default = client.post("/api/jobs/publish-site/preflight", json={})
    assert default.status_code == 200
    assert default.get_json() == {
        "life_list_species": 2,
        "checklist_photos": 2,
        "gallery_photos": 0,
        "highlight_buckets": 0,
        "unidentified_photos": 0,
        "image_count": 2,
        "gps_count": 0,
        "data_file_count": 3,
        # Home, Life List and one page per species.
        "page_count": 4,
    }

    with_highlights = client.post("/api/jobs/publish-site/preflight", json={
        "include_highlights": True,
        "limit_per_bucket": 3,
    })
    assert with_highlights.status_code == 200
    assert with_highlights.get_json() == {
        "life_list_species": 2,
        "checklist_photos": 2,
        "gallery_photos": 3,
        "highlight_buckets": 2,
        "unidentified_photos": 1,
        "image_count": 3,
        "gps_count": 0,
        "data_file_count": 3,
        # Home, Life List, Highlights and one page per species; the
        # unidentified photo has no species page.
        "page_count": 5,
    }

    db.close()


def test_publish_site_can_publish_highlights_without_life_list(
    tmp_path, monkeypatch,
):
    app, db, _meta = _seed_publish_app(tmp_path, monkeypatch)
    client = app.test_client()
    dest = tmp_path / "published"

    resp = client.post("/api/jobs/publish-site", json={
        "destination": str(dest),
        "include_life_list": False,
        "include_highlights": True,
        "limit_per_bucket": 1,
    })
    assert resp.status_code == 200

    job = wait_for_job_via_client(client, resp.get_json()["job_id"])
    assert job["status"] == "completed"
    assert job["result"]["exported_images"] == 3

    life = json.loads((dest / "data" / "life-list.json").read_text())
    highlights = json.loads((dest / "data" / "highlights.json").read_text())
    assert life["species"] == []
    assert [bucket["species"] for bucket in highlights["buckets"]] == [
        "Northern Cardinal",
        "House Sparrow",
    ]
    assert len(highlights["unidentified"]["photos"]) == 1

    db.close()


def test_publish_site_requires_at_least_one_content_section(app_and_db):
    app, _db = app_and_db
    resp = app.test_client().post("/api/jobs/publish-site/preflight", json={
        "include_life_list": False,
        "include_highlights": False,
    })
    assert resp.status_code == 400
    assert resp.get_json()["error"] == "select Life List, Highlights, or both"


def test_publish_site_job_can_include_locations(tmp_path, monkeypatch):
    app, db, _meta = _seed_publish_app(tmp_path, monkeypatch)
    client = app.test_client()
    dest = tmp_path / "published"

    resp = client.post("/api/jobs/publish-site", json={
        "destination": str(dest),
        "include_locations": True,
        "include_highlights": True,
    })
    assert resp.status_code == 200
    wait_for_job_via_client(client, resp.get_json()["job_id"])

    life = json.loads((dest / "data" / "life-list.json").read_text())
    cardinal = next(e for e in life["species"] if e["species"] == "Northern Cardinal")
    assert cardinal["locations"] == ["Backyard"]
    highlights = json.loads((dest / "data" / "highlights.json").read_text())
    cardinal_photo = highlights["buckets"][0]["photos"][0]
    assert set(cardinal_photo["keyword_names"].split(",")) == {"Northern Cardinal", "Backyard"}
    # Folder paths stay private even when locations are published.
    assert "folder_path" not in cardinal_photo

    db.close()


def test_publish_unedited_raw_uses_camera_render_for_photo_and_thumbnail(tmp_path, monkeypatch):
    import image_loader

    app, db, meta = _seed_publish_app(tmp_path, monkeypatch)
    raw = meta["photos_dir"] / "cardinal.NEF"
    raw.touch()
    working = meta["vireo_dir"] / "working"
    working.mkdir(exist_ok=True)
    Image.new("RGB", (1200, 800), (40, 40, 40)).save(working / "dark.jpg")
    db.conn.execute(
        """UPDATE photos SET filename='cardinal.NEF', extension='.nef',
           working_copy_path='working/dark.jpg' WHERE id=?""", (meta["p1"],),
    )
    db.conn.commit()

    def decode_raw(path, max_size, raw_decode):
        assert path == raw
        assert raw_decode == image_loader.RAW_DECODE_CAMERA_RENDERED
        return Image.new("RGB", (1200, 800), (160, 160, 160))

    monkeypatch.setattr(image_loader, "_load_raw", decode_raw)
    dest = tmp_path / "published"
    client = app.test_client()
    response = client.post("/api/jobs/publish-site", json={
        "destination": str(dest), "max_size": 900,
    })
    job = wait_for_job_via_client(client, response.get_json()["job_id"])
    assert job["result"]["errors"] == []
    life = json.loads((dest / "data/life-list.json").read_text())
    best = next(e["best"] for e in life["species"] if e["best"]["id"] == meta["p1"])
    for key, width in (("image", 900), ("thumb", 640)):
        with Image.open(dest / best[key]) as jpeg:
            assert jpeg.width == width
            assert jpeg.getpixel((0, 0))[0] == pytest.approx(160, abs=1)
    db.close()


def test_publish_names_an_edited_raw_rendered_from_the_camera_jpeg(tmp_path, monkeypatch):
    import image_loader

    app, db, meta = _seed_publish_app(tmp_path, monkeypatch)
    (meta["photos_dir"] / "cardinal.NEF").touch()
    db.conn.execute(
        """UPDATE photos SET filename='cardinal.NEF', extension='.nef', companion_path=NULL,
           working_copy_path=NULL, width=1200, height=800 WHERE id=?""", (meta["p1"],),
    )
    db.set_photo_edit_recipe(meta["p1"], {"adjustments": {"exposure": 0.5}})
    db.commit()
    # libraw cannot decode the file, so the loader returns the embedded JPEG.
    monkeypatch.setattr(image_loader, "_load_raw", lambda *a, **kw: Image.new("RGB", (1200, 800), "gray"))
    dest = tmp_path / "published"
    client = app.test_client()
    response = client.post("/api/jobs/publish-site", json={"destination": str(dest), "max_size": 900})
    job = wait_for_job_via_client(client, response.get_json()["job_id"])
    assert job["result"]["errors"] == []
    assert job["result"]["camera_jpeg_count"] == 1
    assert job["result"]["camera_jpeg_files"] == ["cardinal.NEF"]
    assert "camera_jpeg" not in (dest / "data/life-list.json").read_text()
    db.close()


def test_publish_site_job_rejects_relative_destination(app_and_db):
    app, _db = app_and_db
    resp = app.test_client().post("/api/jobs/publish-site", json={
        "destination": "relative/out",
    })
    assert resp.status_code == 400


def test_publish_float_image_records_both_jpeg_sizes(tmp_path, monkeypatch):
    import numpy as np
    import site_publish
    from float_image import FloatImage

    app, db, _meta = _seed_publish_app(tmp_path, monkeypatch)

    def load_render(*args, **kwargs):
        return FloatImage(np.full((720, 960, 3), 0.5, dtype=np.float32), encoding="srgb")

    monkeypatch.setattr(site_publish, "load_export_image", load_render)
    client = app.test_client()
    dest = tmp_path / "published"
    response = client.post("/api/jobs/publish-site", json={"destination": str(dest)})
    job = wait_for_job_via_client(client, response.get_json()["job_id"])
    assert job["status"] == "completed", job["errors"]
    life = json.loads((dest / "data/life-list.json").read_text())
    best = life["species"][0]["best"]
    for key, expected in (("image", (960, 720)), ("thumb", (640, 480))):
        with Image.open(dest / best[key]) as jpeg:
            assert jpeg.size == expected
            assert jpeg.size == (best[f"{key}_width"], best[f"{key}_height"])
    db.close()


@pytest.mark.parametrize("stage", ["load", "encode", "resize", "thumbnail"])
def test_publish_skips_one_bad_photo_across_sections(tmp_path, monkeypatch, stage):
    import site_publish

    app, db, meta = _seed_publish_app(tmp_path, monkeypatch)
    client = app.test_client()
    dest = tmp_path / "published"
    load = site_publish.load_export_image

    def fail_one(photo, *args, **kwargs):
        if photo["id"] != meta["p1"]:
            return load(photo, *args, **kwargs)
        if stage == "load":
            raise ValueError("bad pixels")
        img = load(photo, *args, **kwargs)
        save = img.save

        def encode(*args, **kwargs):
            if stage == "encode" or max(img.size) <= site_publish.THUMB_LONG_EDGE:
                raise OSError("bad pixels")
            save(*args, **kwargs)

        def resize(*args):
            raise AttributeError("bad pixels")

        if stage == "resize":
            img.thumbnail = resize
        else:
            img.save = encode
        return img

    monkeypatch.setattr(site_publish, "load_export_image", fail_one)
    response = client.post("/api/jobs/publish-site", json={
        "destination": str(dest), "include_highlights": True, "cover_id": meta["p1"],
    })
    job = wait_for_job_via_client(client, response.get_json()["job_id"])
    assert job["status"] == "completed"
    result = job["result"]
    assert result["photo_count"] == 3
    assert result["exported_images"] == 2
    assert not db.photo_exports.publications(meta["p1"])
    records = db.conn.execute("SELECT photo_id, destination, details FROM publications").fetchall()
    assert len(records) == 2
    assert all(row["destination"] == "Website" and json.loads(row["details"])["folder"] == str(dest) for row in records)
    assert all((dest / json.loads(row["details"])["image"]).exists() for row in records)
    assert job["errors"] == result["errors"] == ["cardinal.jpg: bad pixels"]
    assert "2 of 3 photos" in job["summary"]
    assert len(list(dest.rglob("*.jpg"))) == 4
    for page in dest.rglob("*.html"):
        assert all(path.is_file() for path in _site_links(page, dest))
    assert "cardinal.jpg" not in (dest / "index.html").read_text(encoding="utf-8")
    assert not list(dest.glob(".vireo-publish-*"))
    db.close()


@pytest.mark.parametrize("failure", ["all_photos", "no_space", "write", "memory"])
def test_publish_preserves_previous_site_on_total_or_system_failure(tmp_path, monkeypatch, failure):
    import errno
    from pathlib import Path

    import site_publish

    app, db, _meta = _seed_publish_app(tmp_path, monkeypatch)
    client = app.test_client()
    dest = tmp_path / "site"
    options = {"destination": str(dest), "include_highlights": True}

    def publish():
        response = client.post("/api/jobs/publish-site", json=options)
        return wait_for_job_via_client(client, response.get_json()["job_id"])

    def snapshot():
        return {p: p.read_bytes() for p in dest.rglob("*") if p.is_file()}

    assert publish()["status"] == "completed"
    previous = snapshot()
    options["quality"] = 80  # The finished JPEGs of the first publish do not fit.
    load = site_publish.load_export_image
    write = Path.write_bytes
    attempted = []

    def failing_load(photo, *args, **kwargs):
        attempted.append(photo["filename"])
        if failure == "all_photos":
            raise ValueError("bad pixels")
        if len(attempted) == 2:
            if failure == "no_space":
                raise OSError(errno.ENOSPC, "disk full")
            if failure == "memory":
                raise MemoryError()
        return load(photo, *args, **kwargs)

    def failing_write(path, data):
        if path.parent.name == "thumbs" and len(attempted) == 2:
            raise PermissionError("write denied")
        return write(path, data)

    monkeypatch.setattr(site_publish, "load_export_image", failing_load)
    if failure == "write":
        monkeypatch.setattr(Path, "write_bytes", failing_write)
    job = publish()
    assert job["status"] == "failed"
    if failure == "all_photos":
        assert len(attempted) == 3
        assert job["result"]["data_files"] == []
        assert job["result"]["errors"] == [f"{name}: bad pixels" for name in attempted]
    else:
        assert len(attempted) == 2
        reason = {"write": "write denied", "no_space": "disk full", "memory": "Not enough memory"}
        assert reason[failure] in job["error"]
    assert snapshot() == previous
    assert not list(dest.glob(".vireo-publish-*"))
    db.close()


@pytest.mark.parametrize("cropped", [False, True])
def test_publish_renders_saved_edits_from_original(tmp_path, monkeypatch, cropped):
    app, db, meta = _seed_publish_app(tmp_path, monkeypatch)
    if cropped:
        db.set_photo_edit_recipe(meta["p1"], {"crop": {"x": 0, "y": 0, "w": 0.5, "h": 1}})
        db.commit()
    developed = meta["photos_dir"] / "developed"
    developed.mkdir(parents=True)
    Image.new("RGB", (1200, 800), (0, 0, 255)).save(developed / "cardinal.jpg")

    client = app.test_client()
    destination = tmp_path / "published"
    response = client.post("/api/jobs/publish-site", json={
        "destination": str(destination), "max_size": 800,
    })
    job = wait_for_job_via_client(client, response.get_json()["job_id"])
    assert job["status"] == "completed"
    assert job["result"]["errors"] == []
    manifest = json.loads((destination / "data/life-list.json").read_text())
    cardinal = next(s for s in manifest["species"] if s["species"] == "Northern Cardinal")
    with Image.open(destination / cardinal["best"]["image"]) as image:
        assert image.size == ((600, 800) if cropped else (800, 533))
        red, _, blue = image.getpixel((0, 0))
        assert red > blue
    db.close()


@pytest.mark.parametrize("job_type", ["export", "publish-site"])
def test_export_jobs_stop_between_photos_when_cancelled(tmp_path, monkeypatch, job_type):
    import export

    app, db, _meta = _seed_publish_app(tmp_path, monkeypatch)
    started, release = threading.Event(), threading.Event()
    original_load = export.load_image
    loaded = []

    def controlled_load(path, *args, **kwargs):
        loaded.append(path)
        if len(loaded) == 1:
            started.set()
            assert release.wait(synchronization_timeout(10)), "cancel request never arrived"
        return original_load(path, *args, **kwargs)

    monkeypatch.setattr(export, "load_image", controlled_load)
    client = app.test_client()
    destination = tmp_path / "cancelled"
    destination.mkdir()
    data = destination / "data"
    data.mkdir()
    (data / "site.json").write_text('{"previous":true}')
    options = {"destination": str(destination), "max_size": 512}
    if job_type == "export":
        options["photo_ids"] = [r["id"] for r in db.conn.execute("SELECT id FROM photos")]
    response = client.post(f"/api/jobs/{job_type}", json=options)
    assert response.status_code == 200
    job_id = response.get_json()["job_id"]
    try:
        assert started.wait(10), "export never started"
        assert client.post(f"/api/jobs/{job_id}/cancel").status_code == 200
    finally:
        release.set()
    job = wait_for_job_via_client(client, job_id)
    assert job["status"] == "cancelled"
    assert len(loaded) == 1
    assert len(list(destination.rglob("*.jpg"))) == (1 if job_type == "export" else 0)
    count_key = "exported" if job_type == "export" else "exported_images"
    assert job["result"][count_key] == 1
    assert (data / "site.json").read_text() == '{"previous":true}'
    db.close()


@pytest.mark.parametrize("boundary", [
    "before_commit", "site.json", "life-list.json", "highlights.json",
])
def test_publish_cancellation_is_coordinated_with_manifest_commit(
    tmp_path, monkeypatch, boundary,
):
    import site_publish
    from jobs import JobRunner

    app, db, _meta = _seed_publish_app(tmp_path, monkeypatch)
    reached, release = threading.Event(), threading.Event()
    original_begin = JobRunner.begin_uncancellable
    original_copy = site_publish.shutil.copyfile

    def wait_for_cancel():
        reached.set()
        assert release.wait(synchronization_timeout(10)), "cancel request never arrived"

    def controlled_begin(runner, job_id):
        if boundary == "before_commit":
            wait_for_cancel()
        return original_begin(runner, job_id)

    def controlled_copy(source, destination):
        if getattr(destination, "name", None) == boundary:
            wait_for_cancel()
        return original_copy(source, destination)

    monkeypatch.setattr(JobRunner, "begin_uncancellable", controlled_begin)
    monkeypatch.setattr(site_publish.shutil, "copyfile", controlled_copy)
    destination = tmp_path / "published"
    data = destination / "data"
    data.mkdir(parents=True)
    filenames = ["site.json", "life-list.json", "highlights.json"]
    for filename in filenames:
        (data / filename).write_text('{"previous":true}')

    client = app.test_client()
    response = client.post("/api/jobs/publish-site", json={
        "destination": str(destination), "max_size": 512,
    })
    assert response.status_code == 200
    job_id = response.get_json()["job_id"]
    try:
        assert reached.wait(10), "publish never reached the commit boundary"
        if boundary != "before_commit":
            assert client.post(f"/api/jobs/{job_id}/pause").status_code == 409
        cancelled = client.post(f"/api/jobs/{job_id}/cancel")
        assert cancelled.status_code == (200 if boundary == "before_commit" else 404)
    finally:
        release.set()

    job = wait_for_job_via_client(client, job_id)
    history_count = db.conn.execute("SELECT count(*) FROM publications").fetchone()[0]
    assert history_count == (0 if boundary == "before_commit" else job["result"]["exported_images"])
    if boundary == "before_commit":
        assert job["status"] == "cancelled"
        assert job["result"]["data_files"] == []
        for filename in filenames:
            assert (data / filename).read_text() == '{"previous":true}'
    else:
        assert job["status"] == "completed"
        assert job["result"]["data_files"] == [f"data/{name}" for name in filenames]
        manifests = [json.loads((data / name).read_text()) for name in filenames]
        assert manifests[0]["generated_at"] == manifests[1]["meta"]["generated_at"]
        assert manifests[0]["generated_at"] == manifests[2]["meta"]["generated_at"]
    db.close()


@pytest.mark.parametrize("action", ["resume", "cancel", "shutdown"])
def test_publish_handoff_honors_pending_pause(tmp_path, monkeypatch, action):
    from jobs import JobRunner
    from wait import wait_for_job

    app, db, _meta = _seed_publish_app(tmp_path, monkeypatch)
    reached, release = threading.Event(), threading.Event()
    original_begin = JobRunner.begin_uncancellable

    def controlled_begin(runner, job_id):
        reached.set()
        assert release.wait(synchronization_timeout(10))
        return original_begin(runner, job_id)

    monkeypatch.setattr(JobRunner, "begin_uncancellable", controlled_begin)
    destination = tmp_path / "published"
    data = destination / "data"
    data.mkdir(parents=True)
    names = ["site.json", "life-list.json", "highlights.json"]
    for name in names:
        (data / name).write_text('{"previous":true}')
    client = app.test_client()
    runner = app._job_runner
    response = client.post("/api/jobs/publish-site", json={
        "destination": str(destination), "max_size": 512,
    })
    assert response.status_code == 200
    job_id = response.get_json()["job_id"]
    try:
        assert reached.wait(10)
        assert client.post(f"/api/jobs/{job_id}/pause").status_code == 200
        release.set()
        wait_for_job(lambda: runner.get(job_id), terminal=("paused",), timeout=5)
        for name in names:
            assert (data / name).read_text() == '{"previous":true}'
        assert list(destination.glob(".vireo-publish-*"))
        if action == "shutdown":
            assert runner.shutdown(timeout=5)
        else:
            assert client.post(f"/api/jobs/{job_id}/{action}").status_code == 200
        job = wait_for_job_via_client(client, job_id)
        assert job["status"] == ("completed" if action == "resume" else "cancelled")
        assert not list(destination.glob(".vireo-publish-*"))
        for name in names:
            assert ((data / name).read_text() == '{"previous":true}') == (action != "resume")
    finally:
        release.set()
        runner.shutdown(timeout=5)
        db.close()


@pytest.mark.parametrize("phase", ["image", "manifest"])
@pytest.mark.parametrize("outcome", ["cancel", "complete", "error"])
def test_republish_stages_files_until_commit(tmp_path, monkeypatch, phase, outcome):
    import site_publish

    app, db, meta = _seed_publish_app(tmp_path, monkeypatch)
    client = app.test_client()
    destination = tmp_path / "published"
    options = {"destination": str(destination), "max_size": 512}
    response = client.post("/api/jobs/publish-site", json=options)
    job = wait_for_job_via_client(client, response.get_json()["job_id"])
    assert job["status"] == "completed"
    previous = {
        path.relative_to(destination): path.read_bytes()
        for path in destination.rglob("*") if path.is_file()
    }
    for path in meta["photos_dir"].glob("*.jpg"):
        Image.new("RGB", (1200, 800), (0, 0, 255)).save(path)

    reached, release = threading.Event(), threading.Event()
    original_export = site_publish._export_image
    original_write = site_publish._write_json

    def pause_once():
        if reached.is_set():
            return
        reached.set()
        assert release.wait(synchronization_timeout(10)), "publish was never released"
        if outcome == "error":
            raise OSError("staging write failed")

    def controlled_export(*args, **kwargs):
        result = original_export(*args, **kwargs)
        if phase == "image":
            pause_once()
        return result

    def controlled_write(path, payload):
        result = original_write(path, payload)
        if phase == "manifest":
            pause_once()
        return result

    monkeypatch.setattr(site_publish, "_export_image", controlled_export)
    monkeypatch.setattr(site_publish, "_write_json", controlled_write)
    response = client.post("/api/jobs/publish-site", json=options)
    job_id = response.get_json()["job_id"]
    try:
        assert reached.wait(10), "republish never reached staging"
        for path, contents in previous.items():
            assert (destination / path).read_bytes() == contents
        if outcome == "cancel":
            assert client.post(f"/api/jobs/{job_id}/cancel").status_code == 200
    finally:
        release.set()

    job = wait_for_job_via_client(client, job_id)
    assert job["status"] == {
        "cancel": "cancelled", "complete": "completed", "error": "failed",
    }[outcome]
    assert not list(destination.glob(".vireo-publish-*"))
    current = {
        path.relative_to(destination): path.read_bytes()
        for path in destination.rglob("*") if path.is_file()
    }
    assert current.keys() == previous.keys()
    if outcome == "complete":
        for path, contents in previous.items():
            # Pages and assets name the same files and species, so
            # only the photos and manifests change.
            if path.suffix not in {".html", ".css", ".js"}:
                assert current[path] != contents
        for path in destination.rglob("*.jpg"):
            with Image.open(path) as image:
                red, _, blue = image.getpixel((0, 0))
                assert blue > red
    else:
        assert current == previous
    db.close()


@pytest.mark.skipif(os.name != "posix", reason="POSIX write permissions")
@pytest.mark.parametrize("protection", ["directories", "manifest"])
def test_republish_checks_access_before_commit(tmp_path, monkeypatch, protection):
    app, db, meta = _seed_publish_app(tmp_path, monkeypatch)
    client = app.test_client()
    destination = tmp_path / "published"
    options = {"destination": str(destination), "max_size": 512}
    response = client.post("/api/jobs/publish-site", json=options)
    job = wait_for_job_via_client(client, response.get_json()["job_id"])
    assert job["status"] == "completed"
    previous = {
        path.relative_to(destination): path.read_bytes()
        for path in destination.rglob("*") if path.is_file()
    }
    for path in meta["photos_dir"].glob("*.jpg"):
        Image.new("RGB", (1200, 800), (0, 0, 255)).save(path)

    protected = (
        [destination / "data", destination / "images/photos"]
        if protection == "directories" else [destination / "data/highlights.json"]
    )
    try:
        for path in protected:
            path.chmod(0o555 if path.is_dir() else 0o444)
            if os.access(path, os.W_OK):
                pytest.skip("current user can bypass write protection")
        response = client.post("/api/jobs/publish-site", json=options)
        job = wait_for_job_via_client(client, response.get_json()["job_id"])
        if protection == "directories":
            assert job["status"] == "completed"
            for path, contents in previous.items():
                if path.suffix not in {".html", ".css", ".js"}:
                    assert (destination / path).read_bytes() != contents
        else:
            assert job["status"] == "failed"
            for path, contents in previous.items():
                assert (destination / path).read_bytes() == contents
        assert not list(destination.glob(".vireo-publish-*"))
    finally:
        for path in protected:
            path.chmod(0o755 if path.is_dir() else 0o644)
        db.close()


@pytest.mark.parametrize('failure_point', ['backup', 'image', 'manifest'])
@pytest.mark.parametrize('protected_directories', [False, True])
def test_failed_republish_restores_previous_site(
    tmp_path, monkeypatch, failure_point, protected_directories,
):
    import errno
    from pathlib import Path

    import site_publish

    app, db, meta = _seed_publish_app(tmp_path, monkeypatch)
    client = app.test_client()
    destination = tmp_path / 'published'
    options = {'destination': str(destination), 'max_size': 512}
    response = client.post('/api/jobs/publish-site', json=options)
    assert wait_for_job_via_client(client, response.get_json()['job_id'])['status'] == 'completed'
    previous = {p.relative_to(destination): (p.read_bytes(), p.stat())
                for p in destination.rglob('*') if p.is_file()}
    for path in meta['photos_dir'].glob('*.jpg'):
        Image.new('RGB', (1200, 800), (0, 0, 255)).save(path)
    original_copy = site_publish.shutil.copyfile

    def fail_copy(source, target):
        target = Path(target)
        fail = (failure_point == 'backup' and target.parent.name == 'rollback'
                or failure_point == 'image' and target.parent == destination / 'images/photos'
                or failure_point == 'manifest' and target == destination / 'data/life-list.json')
        if fail:
            target.write_bytes(b'partial file')
            raise OSError(errno.ENOSPC, 'Injected disk full')
        return original_copy(source, target)

    monkeypatch.setattr(site_publish.shutil, 'copyfile', fail_copy)
    protected = [destination / 'data', destination / 'images/photos'] if protected_directories else []
    try:
        for path in protected:
            path.chmod(0o555)
            if os.access(path, os.W_OK):
                pytest.skip('current user bypasses directory protection')
        response = client.post('/api/jobs/publish-site', json=options)
        job = wait_for_job_via_client(client, response.get_json()['job_id'])
        assert job['status'] == 'failed'
        for rel, (contents, stat) in previous.items():
            path = destination / rel
            assert path.read_bytes() == contents
            assert path.stat().st_ino == stat.st_ino
            assert path.stat().st_mode == stat.st_mode
        assert not list(destination.glob('.vireo-publish-*'))
    finally:
        for path in protected:
            path.chmod(0o755)
        db.close()


def test_failed_first_publish_removes_partial_new_files(tmp_path, monkeypatch):
    import site_publish

    app, db, _meta = _seed_publish_app(tmp_path, monkeypatch)
    client = app.test_client()
    destination = tmp_path / 'published'
    original_copy = site_publish.shutil.copyfile

    def fail_manifest(source, target):
        if target == destination / 'data/life-list.json':
            target.write_bytes(b'partial')
            raise OSError('Disconnected during publish')
        return original_copy(source, target)

    monkeypatch.setattr(site_publish.shutil, 'copyfile', fail_manifest)
    response = client.post('/api/jobs/publish-site', json={'destination': str(destination), 'max_size': 512})
    assert wait_for_job_via_client(client, response.get_json()['job_id'])['status'] == 'failed'
    assert not [p for p in destination.rglob('*') if p.is_file()]
    db.close()


def test_failed_rollback_retains_recoverable_backups(tmp_path, monkeypatch):
    import site_publish

    app, db, _meta = _seed_publish_app(tmp_path, monkeypatch)
    client = app.test_client()
    destination = tmp_path / 'published'
    options = {'destination': str(destination), 'max_size': 512}
    response = client.post('/api/jobs/publish-site', json=options)
    assert wait_for_job_via_client(client, response.get_json()['job_id'])['status'] == 'completed'
    previous = {p.relative_to(destination).as_posix(): p.read_bytes()
                for p in destination.rglob('*') if p.is_file()}
    original_copy = site_publish.shutil.copyfile

    def fail_manifest(source, target):
        if target == destination / 'data/life-list.json':
            target.write_bytes(b'partial')
            raise OSError('Disconnected during publish')
        return original_copy(source, target)

    def fail_restore(*args, **kwargs):
        raise OSError('Volume remains unavailable')

    monkeypatch.setattr(site_publish.shutil, 'copyfile', fail_manifest)
    monkeypatch.setattr(site_publish.shutil, 'copyfileobj', fail_restore)
    response = client.post('/api/jobs/publish-site', json=options)
    job = wait_for_job_via_client(client, response.get_json()['job_id'])
    assert job['status'] == 'failed'
    backups = list(destination.glob('.vireo-publish-*'))
    assert len(backups) == 1
    recovery = json.loads((backups[0] / 'recovery.json').read_text())
    for rel, contents in previous.items():
        assert (backups[0] / recovery[rel]).read_bytes() == contents
    assert str(backups[0]) in job['error']
    db.close()


@pytest.mark.parametrize('case_alias', [False, True])
def test_publish_waiting_for_same_destination_can_be_cancelled(tmp_path, monkeypatch, case_alias):
    import site_publish

    entered = threading.Event()
    release = threading.Event()
    calls = []
    results = []

    def held_commit(destination, staging, paths, cancel_check, begin_commit):
        calls.append(staging)
        if len(calls) > 1:
            return True
        entered.set()
        assert release.wait(synchronization_timeout(5)), 'commit was not released'
        return True

    monkeypatch.setattr(site_publish, '_commit_site_locked', held_commit)
    first = threading.Thread(target=lambda: results.append(
        site_publish._commit_site(tmp_path, tmp_path / 'first', [])))
    first.start()
    try:
        assert entered.wait(synchronization_timeout(5)), 'first commit never started'
        destination = tmp_path.with_name(tmp_path.name.upper()) if case_alias else tmp_path
        assert not site_publish._commit_site(destination, tmp_path / 'second', [], lambda: True)
        assert calls == [tmp_path / 'first']
    finally:
        release.set()
        first.join(synchronization_timeout(5))
    assert not first.is_alive()
    assert results == [True]


def _site_links(page_path, destination):
    """Every local href/src on a published page, resolved against the site."""
    import re

    html = page_path.read_text(encoding="utf-8")
    links = re.findall(r'(?:href|src)="([^"#]+)', html)
    return [(page_path.parent / link).resolve() for link in links
            if not link.startswith(("http:", "https:"))]


def test_publish_site_writes_a_browsable_website(tmp_path, monkeypatch):
    app, db, meta = _seed_publish_app(tmp_path, monkeypatch)
    client = app.test_client()
    dest = tmp_path / "published"

    resp = client.post("/api/jobs/publish-site", json={
        "destination": str(dest),
        "include_highlights": True,
        "photos_per_species": 2,
        "site_title": "  Backyard   Birds ",
        "max_size": 512,
    })
    job = wait_for_job_via_client(client, resp.get_json()["job_id"])
    assert job["status"] == "completed"
    result = job["result"]
    assert result["index_file"] == str(dest / "index.html")
    assert set(result["pages"]) == {
        "index.html", "life-list.html", "highlights.html",
        "species/northern-cardinal.html", "species/house-sparrow.html",
        "assets/site.css", "assets/viewer.js",
    }

    index = (dest / "index.html").read_text(encoding="utf-8")
    assert "<title>Backyard Birds</title>" in index
    assert "2 species · 3 photos" in index
    life = (dest / "life-list.html").read_text(encoding="utf-8")
    assert 'href="species/northern-cardinal.html"' in life
    cardinal = (dest / "species/northern-cardinal.html").read_text(encoding="utf-8")
    assert 'href="../assets/site.css"' in cardinal
    assert "Jan 15, 2024" in cardinal

    # Every page's links and images resolve inside the published folder, so
    # the site works opened from disk and uploaded anywhere.
    for rel_path in result["pages"]:
        if not rel_path.endswith(".html"):
            continue
        for target in _site_links(dest / rel_path, dest):
            assert target.is_file(), f"{rel_path} links to missing {target}"
            assert target.is_relative_to(dest.resolve())

    # Galleries load thumbnails; the manifests record both sizes.
    life_json = json.loads((dest / "data" / "life-list.json").read_text())
    best = next(e for e in life_json["species"] if e["species"] == "Northern Cardinal")["best"]
    assert best["thumb"].startswith("images/thumbs/")
    assert (best["image_width"], best["image_height"]) == (512, 341)
    with Image.open(dest / best["thumb"]) as thumb:
        assert max(thumb.size) <= 640
        assert thumb.size == (best["thumb_width"], best["thumb_height"])
    site = json.loads((dest / "data" / "site.json").read_text())
    assert site["title"] == "Backyard Birds"
    assert "index.html" in site["pages"]

    # Pages never reveal where the originals live, nor private locations.
    for page in dest.rglob("*.html"):
        text = page.read_text(encoding="utf-8")
        assert str(meta["photos_dir"]) not in text
        assert "Backyard<" not in text and "Backyard," not in text
    db.close()


def test_publish_site_refuses_to_replace_pages_it_did_not_write(tmp_path, monkeypatch):
    app, db, _meta = _seed_publish_app(tmp_path, monkeypatch)
    client = app.test_client()
    dest = tmp_path / "my-site"
    dest.mkdir()
    own_page = "<!DOCTYPE html><title>My own site</title>"
    (dest / "index.html").write_text(own_page)

    resp = client.post("/api/jobs/publish-site", json={"destination": str(dest)})
    job = wait_for_job_via_client(client, resp.get_json()["job_id"])

    assert job["status"] == "failed"
    assert "index.html" in job["result"]["errors"][0]
    assert "not made by Vireo" in job["result"]["errors"][0]
    assert (dest / "index.html").read_text() == own_page
    # It stopped before exporting anything.
    assert sorted(p.name for p in dest.iterdir()) == ["index.html"]

    # With pages off, the same folder takes the data and photos as before.
    resp = client.post("/api/jobs/publish-site", json={
        "destination": str(dest), "include_pages": False,
    })
    job = wait_for_job_via_client(client, resp.get_json()["job_id"])
    assert job["status"] == "completed"
    assert job["result"]["pages"] == []
    assert job["result"]["index_file"] is None
    assert (dest / "index.html").read_text() == own_page
    assert (dest / "data" / "life-list.json").exists()
    assert not (dest / "life-list.html").exists()
    db.close()


def test_republishing_replaces_vireo_pages(tmp_path, monkeypatch):
    app, db, _meta = _seed_publish_app(tmp_path, monkeypatch)
    client = app.test_client()
    dest = tmp_path / "published"
    for title in ("First", "Second"):
        resp = client.post("/api/jobs/publish-site", json={
            "destination": str(dest), "site_title": title,
        })
        job = wait_for_job_via_client(client, resp.get_json()["job_id"])
        assert job["status"] == "completed"
    assert "<title>Second</title>" in (dest / "index.html").read_text(encoding="utf-8")
    db.close()


def test_publish_site_rejects_bad_page_options(tmp_path, monkeypatch):
    app, db, _meta = _seed_publish_app(tmp_path, monkeypatch)
    client = app.test_client()
    for body, message in (
        ({"site_title": 5}, "site_title must be a string"),
        ({"site_title": "x" * 121}, "at most 120"),
        ({"include_pages": "maybe"}, "include_pages must be a boolean"),
    ):
        resp = client.post("/api/jobs/publish-site/preflight", json=body)
        assert resp.status_code == 400
        assert message in resp.get_json()["error"]
    resp = client.post("/api/jobs/publish-site/preflight", json={"include_pages": False})
    assert resp.get_json()["page_count"] == 0
    db.close()


def test_published_site_action_opens_only_the_jobs_own_site(tmp_path, monkeypatch):
    import export

    app, db, _meta = _seed_publish_app(tmp_path, monkeypatch)
    client = app.test_client()
    opened, revealed = [], []
    monkeypatch.setattr(export, "open_with_default_app", lambda path: opened.append(path) or True)
    monkeypatch.setattr(export, "reveal_exported_files", lambda paths: revealed.extend(paths) or True)

    dest = tmp_path / "published"
    resp = client.post("/api/jobs/publish-site", json={"destination": str(dest)})
    job_id = resp.get_json()["job_id"]
    wait_for_job_via_client(client, job_id)

    assert client.post(f"/api/jobs/{job_id}/published-site", json={"action": "open"}).get_json() == {
        "ok": True, "path": str(dest / "index.html"),
    }
    assert client.post(f"/api/jobs/{job_id}/published-site", json={"action": "reveal"}).status_code == 200
    assert opened == [str(dest / "index.html")]
    assert revealed == [str(dest / "index.html")]

    bad = client.post(f"/api/jobs/{job_id}/published-site", json={"action": "delete"})
    assert bad.status_code == 400
    missing = client.post("/api/jobs/nope/published-site", json={"action": "open"})
    assert missing.status_code == 404

    data_only = client.post("/api/jobs/publish-site", json={
        "destination": str(tmp_path / "data-only"), "include_pages": False,
    }).get_json()["job_id"]
    wait_for_job_via_client(client, data_only)
    no_site = client.post(f"/api/jobs/{data_only}/published-site", json={"action": "open"})
    assert no_site.status_code == 409
    assert opened == [str(dest / "index.html")]
    db.close()


def test_website_lineage_cover_and_map_privacy(tmp_path, monkeypatch):
    app, db, meta = _seed_publish_app(tmp_path, monkeypatch)
    parent = None
    for rank, name, common in [
        ("class", "Aves", "Birds"), ("order", "Passeriformes", "Passerines"),
        ("family", "Cardinalidae", "Cardinals"), ("genus", "Cardinalis", None),
        ("species", "Cardinalis cardinalis", "Northern Cardinal"),
    ]:
        parent = db.conn.execute(
            "INSERT INTO taxa (rank, name, common_name, parent_id) VALUES (?, ?, ?, ?)",
            (rank, name, common, parent),
        ).lastrowid
    db.conn.execute("UPDATE keywords SET taxon_id=? WHERE name='Northern Cardinal'", (parent,))
    db.conn.execute("UPDATE photos SET latitude=32.123456, longitude=-117.283456 WHERE id=?", (meta["p1"],))
    db.conn.commit()
    client = app.test_client()
    dest = tmp_path / "site"
    options = {"destination": str(dest), "include_map": True, "include_highlights": True}
    preview = client.post("/api/jobs/publish-site/preflight", json={**options, "cover_choices": True}).get_json()
    assert preview["mapped_photos"] == preview["gps_count"] == 1
    assert len(preview["covers"]) == 3
    assert preview["page_count"] == 11  # Includes the class, order and genus.

    def publish(**overrides):
        response = client.post("/api/jobs/publish-site", json={**options, **overrides})
        job = wait_for_job_via_client(client, response.get_json()["job_id"])
        assert job["status"] == "completed", job
        assert not job["result"]["errors"]
        return job["result"]["pages"]

    pages = publish(cover_id=meta["p1"])
    assert "families.html" in pages and "map.html" in pages
    assert len([p for p in pages if p.endswith(".html")]) == preview["page_count"]
    assert "Cardinalidae" in (dest / "families.html").read_text(encoding="utf-8")
    assert "32.1°N" in (dest / "map.html").read_text(encoding="utf-8")
    for path in [*dest.rglob("*.html"), *dest.rglob("*.json")]:
        content = path.read_text(encoding="utf-8")
        assert "32.123456" not in content and "117.283456" not in content
        assert "Backyard" not in content
        if path.suffix == ".html":
            assert all(target.is_file() for target in _site_links(path, dest))
    publish(include_map=False, include_locations=True, family_home=True)
    assert 'data-family="Cardinalidae"' in (dest / "index.html").read_text(encoding="utf-8")
    catalog = dest / "assets/guide-data.js"
    assert "Cardinalidae" in catalog.read_text(encoding="utf-8")
    assert "32.123456" not in catalog.read_text(encoding="utf-8")
    assert not (dest / "map.html").exists()
    assert "map.html" not in (dest / "index.html").read_text(encoding="utf-8")
    (dest / "map.html").write_text("my custom map", encoding="utf-8")
    publish(include_map=False, include_life_list=False)
    assert not catalog.exists() and not (dest / "families.html").exists()
    assert (dest / "map.html").read_text(encoding="utf-8") == "my custom map"
    db.close()


def _competing_frames(tmp_path, monkeypatch):
    import numpy as np
    import publication

    app, db, meta = _seed_publish_app(tmp_path, monkeypatch)
    # The current leader is a solid red frame. The last photo has the bird in
    # the center but no stored quality features or prior edit.
    pixels = np.full((2400, 3600, 3), 65, dtype=np.uint8)
    block = (np.indices((720, 1080)).sum(axis=0) // 8 % 2) * 75 + 55
    pixels[840:1560, 1260:2340, :] = block[..., None]
    original = meta["photos_dir"] / "alternate.jpg"
    Image.fromarray(pixels).save(original)
    pid = photo_ingest.add_photo(
        db, folder_id=db.photos.get(meta["p1"])["folder_id"], filename=original.name, extension=".jpg",
        file_size=original.stat().st_size, file_mtime=2., timestamp="2024-01-16T10:00:00", width=3600, height=2400,
    )
    taxon = db.conn.execute(
        "INSERT INTO taxa (rank,name,common_name,inat_id) VALUES ('species','Cardinalis cardinalis','Northern Cardinal',9083)"
    ).lastrowid
    keyword = db.conn.execute("SELECT id FROM keywords WHERE name='Northern Cardinal'").fetchone()[0]
    db.conn.execute("UPDATE keywords SET taxon_id=? WHERE id=?", (taxon, keyword))
    keyword_tagging.tag_photo(db, pid, keyword)
    db.commit()
    monkeypatch.setattr(publication.detector, "MEGADETECTOR_ONNX_PATH", str(original))
    monkeypatch.setattr(publication.detector, "preview_animals", lambda image, floor: [
        {"confidence": .95, "box": dict(x=.35, y=.35, w=.3, h=.3)},
    ])
    return app.test_client(), db, pid, taxon, original


def test_album_preparation_only_compares_confirmed_species(tmp_path, monkeypatch):
    import publication

    client, db, pid, _, _ = _competing_frames(tmp_path, monkeypatch)
    with db.transaction():
        tid = db.conn.execute("INSERT INTO taxa (rank, name) VALUES ('genus', 'Passer')").lastrowid
        db.conn.execute("UPDATE keywords SET taxon_id=? WHERE name='House Sparrow'", (tid,))
        keyword_tagging.tag_photo(db, 3, db.keywords.add("Unlinked bird", is_species=True))
    seen = []
    choose = publication.Publication.choose

    def compare(run, entry, **kwargs):
        seen.append(entry["taxon_rank"])
        return choose(run, entry, **kwargs)

    monkeypatch.setattr(publication.Publication, "choose", compare)
    manifest = client.post("/api/library/preview", json={
        "view": {"version": 1, "source": {"kind": "library"}}, "action": "export", "selection": [1, 2, 3, pid],
    }).json
    start = client.post("/api/jobs/prepare-export", json={"library_manifest": manifest["token"], "mode": "species"})
    job = wait_for_job_via_client(client, start.json["job_id"])
    assert job["status"] == "completed", job
    assert seen == ["species"]
    assert list(job["result"]["selected"]) == [str(pid)]
    db.close()


def test_publish_species_to_google_keeps_prepared_winner_and_location(tmp_path, monkeypatch):
    from metadata import exiftool_available, extract_metadata

    if not exiftool_available():
        pytest.skip("ExifTool required for writing metadata")
    client, db, pid, _, source = _competing_frames(tmp_path, monkeypatch)
    before = source.read_bytes()
    google = client.application.extensions["publishing_schedule"].google
    google.save(dict(connection="test", profile="profile", email="owner@example.org", albums={}, rules=[]))
    with db.transaction():
        db.conn.execute("UPDATE photos SET latitude=-22.91234,longitude=-43.12345 WHERE id=?", (pid,))
    sent = tmp_path / "published.jpg"
    monkeypatch.setattr(google, "token", lambda connection: "access")
    monkeypatch.setattr(google, "album", lambda connection, title: "album")
    monkeypatch.setattr(google, "create", lambda *args: "remote")

    def capture(connection, path):
        sent.write_bytes(path.read_bytes())
        return "upload"

    monkeypatch.setattr(google, "upload", capture)
    manifest = client.post("/api/library/preview", json={
        "view": {"version": 1, "source": {"kind": "library"}}, "action": "export", "selection": [1, pid],
    }).json
    body = {"library_manifest": manifest["token"], "album": "Brazil", "quality": 92, "metadata_fields": ["location"]}
    start = client.post("/api/jobs/prepare-export", json={**body, "mode": "species"})
    prepared = wait_for_job_via_client(client, start.json["job_id"])
    assert prepared["status"] == "completed", prepared
    body["prepared_views"] = prepared["result"]["selected"]
    assert list(body["prepared_views"]) == [str(pid)]
    review = client.post("/api/google-photos/preview", json=body).json
    assert review["new"] == review["automatic"] == review["gps"] == 1, review
    job = client.post("/api/jobs/google-photos", json={**body, "revision": review["revision"]})
    result = wait_for_job_via_client(client, job.json["job_id"])
    assert result["status"] == "completed", result
    with Image.open(sent) as image:
        assert 640 < image.width < 3600
    assert extract_metadata([str(sent)])[str(sent)]["Composite"]["GPSPosition"] == "-22.91234 -43.12345"
    assert db.get_photo_edit_recipe(pid) is None and source.read_bytes() == before
    db.close()


@pytest.mark.parametrize("retry", [False, True])
def test_automatic_site_compares_unscored_original_and_publishes_transient_crop(tmp_path, monkeypatch, retry):
    import detector

    client, db, pid, _, source = _competing_frames(tmp_path, monkeypatch)
    if retry:
        strong = detector.preview_animals
        monkeypatch.setattr(detector, "preview_animals", lambda image, floor: [])
        monkeypatch.setattr(detector, "retry_preview_animals", lambda image, floor, **kwargs: strong(image, floor))
    before = source.read_bytes()
    dest = tmp_path / "site"
    options = {"destination": str(dest), "auto_prepare": True, "max_size": 3600}
    preflight = client.post("/api/jobs/publish-site/preflight", json=options).get_json()
    assert preflight["preparation"]["candidates"] == 3
    resp = client.post("/api/jobs/publish-site", json=options)
    job = wait_for_job_via_client(client, resp.get_json()["job_id"])
    assert job["status"] == "completed", job
    prep = job["result"]["preparation"]
    assert prep["compared"] == 3 and prep["inspected"] == 1
    assert prep["retried"] == prep["recovered"] == int(retry)
    assert prep["automatic_crops"] == prep["automatic_edits"] == 1, prep
    assert prep["review"] and prep["changed"]
    life = json.loads((dest / "data" / "life-list.json").read_text())
    assert len(life["species"]) == 1
    entry = life["species"][0]
    best = entry["best"]
    assert best["id"] == entry["photos"][0]["id"] == pid
    assert len(entry["photos"]) == 1
    assert "preparation" not in life
    with Image.open(dest / best["image"]) as image, Image.open(dest / best["thumb"]) as thumb:
        assert 640 < image.width < 3600 and thumb.width == 640
        assert abs(image.width / image.height - 1.5) < .01
        assert abs(thumb.width / thumb.height - 1.5) < .01
    assert source.read_bytes() == before
    assert db.get_photo_edit_recipe(pid) is None
    assert db.edit_suggestions.get(pid) is None
    assert db.photos.get(pid)["quality_score"] is None
    db.close()


def test_automatic_site_never_replaces_site_if_every_choice_is_held(tmp_path, monkeypatch):
    app, db, _ = _seed_publish_app(tmp_path, monkeypatch)
    client = app.test_client()
    dest = tmp_path / "site"
    dest.mkdir()
    (dest / "index.html").write_text("Last good site")
    resp = client.post("/api/jobs/publish-site", json={"destination": str(dest), "auto_prepare": True})
    job = wait_for_job_via_client(client, resp.get_json()["job_id"])
    assert not job["result"]["ok"]
    assert len(job["result"]["preparation"]["review"]) == 2
    assert (dest / "index.html").read_text() == "Last good site"
    db.close()


def test_inat_preparation_stays_in_trip_and_reuses_exact_thumbnail_edit(tmp_path, monkeypatch):
    from unittest.mock import patch

    import config as cfg

    client, db, pid, taxon, _ = _competing_frames(tmp_path, monkeypatch)
    request = {"species": "Northern Cardinal", "taxon_id": taxon, "photo_id": 1}
    url = "/api/jobs/prepare-inat?trip=1"
    resp = client.post(url + "&date_to=2024-01-15", json=request)
    held = wait_for_job_via_client(client, resp.get_json()["job_id"])
    assert not held["result"]["ok"]
    resp = client.post(url, json={**request, "login": "birder"})
    job = wait_for_job_via_client(client, resp.get_json()["job_id"])
    assert job["status"] == "completed", job
    selected = job["result"]
    assert selected["photo_id"] == pid and selected["preparation"]["compared"] == 2
    proof = selected["publication_token"]
    assert "Northern Cardinal" in job["summary"]
    assert job["result_details"][0].startswith("2 candidate photos checked")
    assert proof not in job["summary"] and proof not in str(job["result_details"])
    assert selected["comparison"]["login"] == "birder"
    assert selected["comparison"]["name"] == "Cardinalis cardinalis"
    headers = {"X-Vireo-Publication": proof}
    prepared = client.get(f"/api/inat/prepare/{pid}", headers=headers).get_json()
    assert prepared["timestamp"] == "2024-01-16T10:00:00"
    assert client.get("/api/inat/prepare/1", headers=headers).status_code == 409
    assert client.get(f"/api/inat/prepare/{pid}", headers={"X-Vireo-Publication": proof + "x"}).status_code == 409
    width = round(prepared["publication_recipe"]["crop"]["w"] * 3600)
    item = {"photo_id": pid, "publication_token": proof}
    with patch("inat_export.write_inat_metadata"):
        resp = client.post("/api/inat/export", json={"submissions": [item], "destination": str(tmp_path / "out")})
        exported = wait_for_job_via_client(client, resp.get_json()["job_id"])
        assert exported["status"] == "completed", exported
        with Image.open(exported["result"]["exported"][0]["path"]) as image:
            assert abs(image.width - width) <= 1
    cfg.save({"inat_token": "test"})

    def upload(**kwargs):
        with Image.open(kwargs["photo_path"]) as image:
            assert abs(image.width - width) <= 1
        return 12345, "url"

    with patch("inat.submit_observation", side_effect=upload) as send:
        resp = client.post("/api/inat/submit", json=item)
        assert resp.status_code == 200, resp.get_json()
        assert not os.path.exists(send.call_args.kwargs["photo_path"])
        assert db.get_photo_edit_recipe(pid) is None
        db.set_photo_edit_recipe(pid, {"rotation": 90})
        db.commit()
        assert client.post("/api/inat/submit", json=item).status_code == 409
        send.assert_called_once()
    db.close()


def test_auto_prepare_honors_a_saved_edit_and_explicit_cover_across_sections(tmp_path, monkeypatch):
    client, db, pid, _, _ = _competing_frames(tmp_path, monkeypatch)
    db.conn.execute("UPDATE photos SET quality_score=.6 WHERE id=?", (pid,))
    db.set_photo_edit_recipe(pid, {"crop": {"x": .25, "y": .25, "w": .5, "h": .5}})
    db.commit()
    dest = tmp_path / "site"
    resp = client.post("/api/jobs/publish-site", json={
        "destination": str(dest), "auto_prepare": True, "max_size": 3600,
        "include_highlights": True, "limit_per_bucket": 2, "cover_id": pid,
    })
    job = wait_for_job_via_client(client, resp.get_json()["job_id"])
    assert job["status"] == "completed", job
    assert job["result"]["preparation"]["automatic_edits"] == 0
    assert job["result"]["exported_images"] == 1
    life = json.loads((dest / "data" / "life-list.json").read_text())
    highlights = json.loads((dest / "data" / "highlights.json").read_text())
    best = life["species"][0]["best"]
    assert best["id"] == pid and best["image_width"] == 1800
    assert highlights["buckets"][0]["photos"][0]["image"] == best["image"]
    assert best["image"] in (dest / "index.html").read_text(encoding="utf-8")
    assert db.get_photo_edit_recipe(pid)["crop"]["w"] == .5
    again = _automatic_publish(client, dest, include_highlights=True, limit_per_bucket=2, cover_id=pid)
    assert again["result"]["preparation"]["reused"] == 2
    assert again["result"]["exported_images"] == 1
    # Changing the Highlights limit leaves the Life List selection intact.
    changed = _automatic_publish(client, dest, include_highlights=True, limit_per_bucket=1, cover_id=pid)
    assert changed["result"]["preparation"]["reused"] == 1
    assert changed["result"]["exported_images"] == 1
    db.close()


def test_changed_source_stops_commit_and_preserves_published_site(tmp_path, monkeypatch):
    import site_publish

    client, db, _, _, source = _competing_frames(tmp_path, monkeypatch)
    original = site_publish._write_site_data

    def replace_source(*args, **kwargs):
        result = original(*args, **kwargs)
        Image.new("RGB", (80, 60)).save(source)
        return result

    monkeypatch.setattr(site_publish, "_write_site_data", replace_source)
    dest = tmp_path / "site"
    dest.mkdir()
    (dest / "old.html").write_text("Previous publication")
    response = client.post("/api/jobs/publish-site", json={"destination": str(dest), "auto_prepare": True})
    job = wait_for_job_via_client(client, response.get_json()["job_id"])
    assert job["status"] == "failed"
    assert "changed" in str(job.get("error"))
    assert [p for p in dest.rglob("*") if p.is_file()] == [dest / "old.html"]
    assert (dest / "old.html").read_text() == "Previous publication"
    db.close()


@pytest.mark.parametrize("rejected", [False, True])
def test_cache_cleanup_during_publishing_does_not_stop_the_website(tmp_path, monkeypatch, rejected):
    import site_publish
    from db import Database

    client, db, pid, _, source = _competing_frames(tmp_path, monkeypatch)
    copy = tmp_path / "vireo/working" / f"{pid}.jpg"
    copy.parent.mkdir(parents=True, exist_ok=True)
    copy.write_bytes(source.read_bytes())
    with db.transaction():
        db.conn.execute("UPDATE photos SET working_copy_path=? WHERE id=?", (f"working/{pid}.jpg", pid))
    original = site_publish._write_site_data

    def drop_working_copy(*args, **kwargs):
        result = original(*args, **kwargs)
        copy.unlink(missing_ok=True)
        other = Database(db._db_path)
        with other.transaction():
            other.conn.execute("UPDATE photos SET working_copy_path=NULL WHERE id=?", (pid,))
            if rejected:
                other.conn.execute("UPDATE photos SET flag='rejected' WHERE id=?", (pid,))
        other.close()
        return result

    monkeypatch.setattr(site_publish, "_write_site_data", drop_working_copy)
    job = _automatic_publish(client, tmp_path / "site")
    if rejected:
        assert job["status"] == "failed", job
        assert "Photos changed while publishing (alternate.jpg)" in job["error"]
    else:
        assert job["status"] == "completed", job
        assert job["result"]["exported_images"] >= 1
    db.close()


def test_publication_comparison_gets_an_eta_before_export_and_resets_it(tmp_path, monkeypatch):
    from itertools import count
    from types import SimpleNamespace

    import job_contract
    from job_runner import events
    from web import export as export_routes

    client, db, *_ = _competing_frames(tmp_path, monkeypatch)
    ticks = count(0, 3)
    clock = SimpleNamespace(monotonic=lambda: next(ticks), time=events.time.time)
    monkeypatch.setattr(job_contract, "time", clock)
    monkeypatch.setattr(export_routes, "time", clock)
    monkeypatch.setattr(events, "time", clock)
    response = client.post("/api/jobs/publish-site", json={
        "destination": str(tmp_path / "site"), "auto_prepare": True, "max_size": 3600,
    })
    job_id = response.get_json()["job_id"]
    job = wait_for_job_via_client(client, job_id, wait_for_history=True)
    assert job["status"] == "completed", job
    progress = [e["data"] for e in client.application._job_runner.get_events(job_id) if e["type"] == "progress"]
    comparing = [p for p in progress if p["phase"] == "Comparing publication candidates"]
    assert [(p["phase_current"], p["phase_total"]) for p in comparing] == [(i, 3) for i in range(4)]
    assert comparing[1]["job_eta"]["range"]
    assert "overall" not in comparing[1]["job_eta"]
    assert comparing[-1]["job_eta"] is None
    publishing = [p for p in progress if p["phase"] == "Publishing website"]
    assert publishing[0]["current"] == 0 and not publishing[0].get("job_eta")
    assert job["progress"]["phase_current"] is None
    assert job["progress"]["total"] == 1
    # A repeat publish can also estimate the time to render the final
    # choices. No private timing fields should enter the public website.
    assert "output_timing" not in (tmp_path / "site" / "data" / "site.json").read_text()
    timing = job["result"]["preparation"]["output_timing"]
    assert timing["placements"] == 2 and timing["seconds"] > 0
    response = client.post("/api/jobs/publish-site", json=job["config"])
    second = response.get_json()["job_id"]
    assert wait_for_job_via_client(client, second)["status"] == "completed"
    again = [e["data"] for e in client.application._job_runner.get_events(second) if e["type"] == "progress"]
    estimate = again[1]["job_eta"]
    assert estimate["overall"][1] > estimate["range"][1]
    db.close()


def _automatic_publish(client, dest, **options):
    response = client.post("/api/jobs/publish-site", json={
        "destination": str(dest), "auto_prepare": True, "max_size": 3600, **options,
    })
    assert response.status_code == 200, response.get_json()
    return wait_for_job_via_client(client, response.get_json()["job_id"])


def test_republish_reuses_the_winner_and_crop_but_builds_a_fresh_site(tmp_path, monkeypatch):
    import publication
    from app import create_app

    client, db, pid, _, _ = _competing_frames(tmp_path, monkeypatch)
    dest = tmp_path / "first"
    first = _automatic_publish(client, dest, include_locations=True)
    assert first["status"] == "completed", first
    prep = first["result"]["preparation"]
    assert prep["automatic_crops"] == 1 and prep["reused"] == 0
    photo = json.loads((dest / "data/life-list.json").read_text())["species"][0]["best"]
    assert photo["id"] == pid
    expected = (dest / photo["image"]).read_bytes()

    # A new job runner and an empty output directory cannot reuse a previous JPEG.
    config = client.application.config
    app = create_app(db_path=config["DB_PATH"], thumb_cache_dir=config["THUMB_CACHE_DIR"])
    second_dest = tmp_path / "second"
    original_rank = publication.Publication._rank
    compared = []

    def rank(self, photos, *args):
        compared.extend(p["filename"] for p in photos)
        return original_rank(self, photos, *args)

    monkeypatch.setattr(publication.Publication, "_rank", rank)
    second = _automatic_publish(app.test_client(), second_dest, site_title="A new title", include_locations=False)
    assert second["status"] == "completed", second
    again = second["result"]["preparation"]
    assert again["reused"] == 1 and again["compared"] == 1 and again["inspected"] == 0
    assert compared == ["sparrow.jpg"]  # No usable winner, so it is checked again.
    assert again["edits"] == prep["edits"] and again["changed"] == prep["changed"]
    assert again["review"] == prep["review"]
    assert (second_dest / photo["image"]).read_bytes() == expected
    assert "A new title" in (second_dest / "index.html").read_text(encoding="utf-8")
    life = json.loads((second_dest / "data/life-list.json").read_text())
    assert life["species"][0]["locations"] == []
    assert not any("checksum" in f.read_text() for f in second_dest.rglob("*.json"))
    assert db.get_photo_edit_recipe(pid) is None and db.photos.get(pid)["quality_score"] is None
    assert not db.species_curation.get_highlights()
    progress = [e["data"] for e in app._job_runner.get_events(second["id"])
                if e["type"] == "progress" and e["data"].get("phase_total")]
    assert (progress[-1]["checked"], progress[-1]["skipped"], progress[-1]["reused"]) == (1, 2, 1)
    db.close()


def test_cached_website_choice_and_replacement_are_checked_against_live_evidence(tmp_path, monkeypatch):
    from publication_species import SubjectCheck, WebsiteSubjects

    client, db, pid, _, source = _competing_frames(tmp_path, monkeypatch)
    with Image.open(source) as img:
        img.resize((1200, 800)).save(source.with_name("cardinal.jpg"))
        img.resize((900, 900)).save(source.with_name("sparrow.jpg"))
    other = db.conn.execute("SELECT id FROM photos WHERE filename='cardinal.jpg'").fetchone()[0]
    db.conn.execute("UPDATE photos SET flag='flagged' WHERE id=?", (pid,))
    region = {"box": dict(x=.35, y=.35, w=.3, h=.3), "confidence": .95, "category": "animal"}
    [bird] = db.detections.save(pid, [region], "megadetector-v6")
    [replacement] = db.detections.save(other, [region], "megadetector-v6")
    db.predictions.add(bird, "Blue Jay", .99, "one")
    db.predictions.add(bird, "Blue Jay", .96, "two")
    db.predictions.add(replacement, "Northern Cardinal", .95, "one")
    db.commit()
    dest = tmp_path / "site"

    def publish():
        job = _automatic_publish(client, dest)
        assert job["status"] == "completed", job
        data = json.loads((dest / "data/life-list.json").read_text())
        return {e["species"]: e["best"]["id"] for e in data["species"]}, job["result"]["preparation"]

    # Seed the cache as an earlier version would, with no subject checks.
    with monkeypatch.context() as previous:
        previous.setattr(WebsiteSubjects, "_check", lambda *args: SubjectCheck())
        original, _ = publish()
        assert original["Northern Cardinal"] == pid

    corrected, prep = publish()
    assert corrected["Northern Cardinal"] == other
    assert prep["reused"] == 1 and prep["compared"] == 1
    repeated, prep = publish()
    assert repeated == corrected
    assert prep["reused"] == 2 and prep["compared"] == 0

    # The unflagged replacement can lose its evidence while the cached Pick
    # and every input to its quality comparison remain unchanged.
    prediction = db.predictions.get_live_rows_by_photo([other])[other][0]
    db.predictions.update_status(prediction["id"], "rejected")
    db.commit()
    held, prep = publish()
    assert held == {"House Sparrow": original["House Sparrow"]}
    assert prep["reused"] == 1 and prep["compared"] == 0
    assert any("Northern Cardinal" in note and "multiple models" in note for note in prep["review"])
    assert all("multiple models" not in path.read_text() for path in dest.rglob("*.json"))
    assert db.photos.get(pid)["flag"] == "flagged" and not db.species_curation.get_highlights()
    db.close()


def test_republish_reconsiders_only_the_changed_species(tmp_path, monkeypatch):
    import publication

    client, db, pid, _, source = _competing_frames(tmp_path, monkeypatch)
    with Image.open(source) as img:
        img.resize((900, 900)).save(source.with_name("sparrow.jpg"))
    dest = tmp_path / "site"
    compared = []
    original_rank = publication.Publication._rank

    def rank(self, photos, *args):
        compared.extend(p["filename"] for p in photos)
        return original_rank(self, photos, *args)

    monkeypatch.setattr(publication.Publication, "_rank", rank)

    def publish(**options):
        compared.clear()
        job = _automatic_publish(client, dest, **options)
        assert job["status"] == "completed", job
        return job["result"]["preparation"]

    assert publish()["reused"] == 0
    assert publish()["reused"] == 2 and not compared
    loser = db.conn.execute("SELECT id FROM photos WHERE filename='cardinal.jpg'").fetchone()[0]
    db.conn.execute("UPDATE photos SET quality_score=.1 WHERE id=?", (loser,))
    db.commit()
    assert publish()["reused"] == 1 and set(compared) == {"cardinal.jpg", "alternate.jpg"}
    db.set_photo_edit_recipe(pid, {"crop": {"x": .25, "y": .25, "w": .5, "h": .5}})
    db.commit()
    assert publish()["reused"] == 1 and "sparrow.jpg" not in compared
    assert json.loads((dest / "data/life-list.json").read_text())["species"][0]["best"]["image_width"] == 1800
    db.conn.execute("UPDATE photos SET flag='flagged' WHERE id=?", (pid,))
    db.commit()
    assert publish()["reused"] == 1 and compared == ["alternate.jpg"]
    db.species_curation.set_global_representative("Northern Cardinal", pid)
    db.commit()
    assert publish()["reused"] == 1 and compared == ["alternate.jpg"]
    assert publish()["reused"] == 2 and not compared
    assert publish(cover_id=pid)["reused"] == 1 and compared == ["alternate.jpg"]
    db.close()


def test_republish_ignores_corrupt_cache_and_survives_cache_write_failure(tmp_path, monkeypatch):
    import site_selections

    client, db, _, _, _ = _competing_frames(tmp_path, monkeypatch)
    dest = tmp_path / "site"
    assert _automatic_publish(client, dest)["status"] == "completed"
    cache, = (tmp_path / "vireo/thumbs/site-selections").glob("*.json")
    assert str(tmp_path) not in cache.read_text()
    cache.write_text("{incomplete")

    def refuse(*args):
        raise OSError("Read-only cache")

    monkeypatch.setattr(site_selections, "atomic_write_bytes", refuse)
    job = _automatic_publish(client, dest)
    assert job["status"] == "completed", job
    assert job["result"]["preparation"]["reused"] == 0
    assert job["result"]["exported_images"] == 1
    db.close()


def test_cached_selection_checks_challengers_and_revalidates_winner_at_commit(tmp_path, monkeypatch):
    import site_publish

    client, db, _, _, source = _competing_frames(tmp_path, monkeypatch)
    dest = tmp_path / "site"
    first = _automatic_publish(client, dest)
    assert first["status"] == "completed"
    loser = source.with_name("cardinal.jpg")
    # A replacement on disk can precede the next catalog scan.
    Image.new("RGB", (800, 600), "black").save(loser)
    updated = _automatic_publish(client, dest)
    assert updated["result"]["preparation"]["reused"] == 0
    assert updated["result"]["preparation"]["compared"] == 3
    cache, = (tmp_path / "vireo/thumbs/site-selections").glob("*.json")
    old_cache = cache.read_bytes()
    old_site = (dest / "index.html").read_bytes()
    original = site_publish._write_site_data

    def replace_winner(*args, **kwargs):
        result = original(*args, **kwargs)
        Image.new("RGB", (640, 480)).save(source)
        return result

    monkeypatch.setattr(site_publish, "_write_site_data", replace_winner)
    failed = _automatic_publish(client, dest, site_title="Do not publish")
    assert failed["status"] == "failed" and "changed" in failed["error"]
    events = client.application._job_runner.get_events(failed["id"])
    assert max(e["data"].get("reused") or 0 for e in events if e["type"] == "progress") == 1
    assert cache.read_bytes() == old_cache
    assert (dest / "index.html").read_bytes() == old_site
    db.close()


def test_new_candidate_and_failed_probe_are_reconsidered(tmp_path, monkeypatch):
    import publication

    client, db, pid, _, source = _competing_frames(tmp_path, monkeypatch)
    dest = tmp_path / "site"
    assert _automatic_publish(client, dest)["status"] == "completed"
    challenger = source.with_name("new.jpg")
    with Image.open(source) as img:
        img.resize((900, 600)).save(challenger)
    photo_id = photo_ingest.add_photo(
        db, folder_id=db.photos.get(pid)["folder_id"], filename=challenger.name, extension=".jpg",
        file_size=challenger.stat().st_size, file_mtime=2., timestamp="2024-01-17T10:00:00", width=900, height=600,
    )
    keyword = db.conn.execute("SELECT id FROM keywords WHERE name='Northern Cardinal'").fetchone()[0]
    keyword_tagging.tag_photo(db, photo_id, keyword)
    db.commit()
    assert _cardinal_status(client) == {"state": "new", "count": 1}
    probe = publication._probe

    def unreadable(row, *args, **kwargs):
        if row["id"] == photo_id:
            raise OSError("temporarily unavailable")
        return probe(row, *args, **kwargs)

    monkeypatch.setattr(publication, "_probe", unreadable)
    partial = _automatic_publish(client, dest)["result"]["preparation"]
    assert partial["reused"] == 0 and partial["unmeasured"] == 1
    status = _cardinal_status(client)
    assert status["state"] == "review" and status["retry"] is True
    assert "could not open or measure 1 of these photos" in status["problem"]
    monkeypatch.setattr(publication, "_probe", probe)
    recovered = _automatic_publish(client, dest)["result"]["preparation"]
    # Only the transient failure needs another probe. The previous winner's measurements survive.
    assert recovered["reused"] == 0 and recovered["inspected"] == 1
    assert recovered["measurements_reused"] >= 1
    assert recovered["unmeasured"] == 0
    db.close()


def test_website_follows_library_source_with_stronger_competitor(tmp_path, monkeypatch):
    app, db, meta = _seed_publish_app(tmp_path, monkeypatch)
    client = app.test_client()
    source = {"catalog": db.library.catalog(), "view": {"version": 1, "source": {"kind": "library"},
              "rules": [{"field": "photo_ids", "value": [meta["p1"]]}]}}
    with db.transaction():
        # A stronger representative of the same species outside the view
        # must not win, leak into the cover list or appear in exported data.
        db.conn.execute("UPDATE photos SET quality_score=1.0 WHERE id=2")
        db.conn.execute("""INSERT INTO photo_keywords(photo_id,keyword_id)
                           SELECT 2,id FROM keywords WHERE name='Northern Cardinal'""")
    payload = dict(library_source=source, include_highlights=True, cover_choices=True)
    for action in ("publish-site", "export-site"):
        path = "/api/jobs/" + action
        pre = client.post(path + "/preflight", json=payload).get_json()
        assert pre["source_count"] == 1, pre
        if action == "publish-site":
            assert pre["image_count"] == pre["life_list_species"] == 1
            assert [cover["id"] for cover in pre["covers"]] == [meta["p1"]]
        else:
            assert pre["photo_count"] == 1
        dest = tmp_path / action
        start = dict(payload, destination=str(dest))
        assert client.post(path, json=start).status_code == 400
        res = client.post(path, json={**start, "source_token": pre["source_token"]})
        assert res.status_code == 200, res.get_json()
        job = wait_for_job_via_client(client, res.get_json()["job_id"])
        assert job["status"] == "completed", job
        assert job["result"]["exported_images"] == 1, job
        for data in dest.rglob("*.json"):
            assert "sparrow.jpg" not in data.read_text()
    assert client.get("/api/website/sites").get_json()["sites"][0]["source"] == source
    assert client.post("/api/jobs/publish-site/preflight", json={"library_source": {}}).status_code == 400
    assert client.post("/api/jobs/publish-site/preflight", json={}).get_json()["image_count"] == 1
    db.close()


def test_library_publish_rejects_changed_metadata_and_a_different_site_source(tmp_path, monkeypatch):
    app, db, meta = _seed_publish_app(tmp_path, monkeypatch)
    client = app.test_client()
    site = str(tmp_path / "site")
    source = {"catalog": db.library.catalog(), "view": {"version": 1, "source": {"kind": "library"}}}
    payload = dict(library_source=source, destination=site, include_map=True)
    url = "/api/jobs/publish-site"

    def preview(body):
        response = client.post(url + "/preflight", json=body)
        assert response.status_code == 200, response.json
        return {**body, "source_token": response.json["source_token"]}

    first = preview(payload)
    with db.transaction():
        db.conn.execute("UPDATE photos SET latitude=10, longitude=20 WHERE id=?", (meta["p1"],))
    assert client.post(url, json=first).status_code == 400
    job = client.post(url, json=preview(payload))
    assert job.status_code == 200, job.json
    done = wait_for_job_via_client(client, job.json["job_id"])
    assert done["status"] == "completed", done
    original = (tmp_path / "site" / "index.html").read_bytes()
    source["view"]["rules"] = [{"field": "photo_ids", "value": [meta["p1"]]}]
    changed = client.post(url, json=preview(payload))
    assert changed.status_code == 400 and "different source" in changed.json["error"]
    assert (tmp_path / "site" / "index.html").read_bytes() == original
    del source["view"]["rules"]
    with db.transaction():
        db.conn.execute("DELETE FROM photo_keywords WHERE photo_id=2")
    narrower = client.post(url, json=preview(payload))
    assert narrower.status_code == 200, narrower.json
    rejected = wait_for_job_via_client(client, narrower.json["job_id"])
    assert rejected["status"] == "failed", rejected
    assert "fresh folder" in str(rejected)
    assert (tmp_path / "site" / "index.html").read_bytes() == original
    db.close()


def test_saved_site_survives_renaming_its_saved_view(tmp_path, monkeypatch):
    app, db, meta = _seed_publish_app(tmp_path, monkeypatch)
    client = app.test_client()
    site = str(tmp_path / "site")
    definition = json.dumps({"version": 1, "source": {"kind": "library"},
                             "rules": [{"field": "photo_ids", "value": [meta["p1"]]}]})
    with db.transaction():
        view = db.library.create("Cardinals", definition, 1)
        other = db.library.create("Other", definition, 1)
    catalog = db.library.catalog()
    url = "/api/jobs/publish-site"

    def publish(source):
        body = dict(library_source=source, destination=site)
        pre = client.post(url + "/preflight", json=body)
        assert pre.status_code == 200, pre.json
        return client.post(url, json={**body, "source_token": pre.json["source_token"]})

    def completes(source):
        res = publish(source)
        assert res.status_code == 200, res.json
        done = wait_for_job_via_client(client, res.json["job_id"])
        assert done["status"] == "completed", done

    completes({"catalog": catalog, "saved_id": view["id"], "revision": view["revision"]})
    with db.transaction():
        renamed = db.library.update({**view, "name": "Red birds"}, view["revision"], 2)
    assert renamed["revision"] == view["revision"] + 1
    current = {"catalog": catalog, "saved_id": view["id"], "revision": renamed["revision"]}
    sites = client.get("/api/website/sites").get_json()["sites"]
    saved = [s["source"] for s in sites if os.path.realpath(s["destination"]) == os.path.realpath(site)]
    assert saved == [current]
    completes(saved[0])
    completes(current)
    different = publish({"catalog": catalog, "saved_id": other["id"], "revision": other["revision"]})
    assert different.status_code == 400 and "different source" in different.json["error"]
    db.close()


def test_inat_preparation_respects_library_view_before_comparing_candidates(tmp_path, monkeypatch):
    client, db, winner, taxon, _ = _competing_frames(tmp_path, monkeypatch)
    source = {"view": {"version": 1, "source": {"kind": "library"},
                       "choices": {"dates": {"op": "under", "id": "2024-01-16"}}}}
    data = {"species": "Northern Cardinal", "taxon_id": taxon, "photo_id": winner, "library_source": source}
    url = "/api/jobs/prepare-inat?trip=1"
    assert client.post(url, json={**data, "library_source": None}).status_code == 400
    response = client.post(url, json=data)
    job = wait_for_job_via_client(client, response.get_json()["job_id"])
    assert job["result"]["photo_id"] == winner and job["result"]["preparation"]["compared"] == 1
    response = client.post(url, json={**data, "photo_id": 1})
    job = wait_for_job_via_client(client, response.get_json()["job_id"])
    assert not job["result"]["ok"]
    db.close()


def _prepare_cardinal(client, taxon, filters=""):
    response = client.post("/api/jobs/prepare-inat?trip=1" + filters, json={
        "species": "Northern Cardinal", "taxon_id": taxon, "photo_id": 1,
    })
    return wait_for_job_via_client(client, response.get_json()["job_id"])["result"]


def _cardinal_status(client, filters=""):
    entries = client.get("/api/life-list?trip=1&photos_per_species=1" + filters).get_json()["species"]
    return next(e for e in entries if e["species"] == "Northern Cardinal").get("preparation")


def _inat_batch(tmp_path, monkeypatch):
    client, db, pid, cardinal, _ = _competing_frames(tmp_path, monkeypatch)
    with db.transaction():
        sparrow = db.conn.execute(
            "INSERT INTO taxa (rank,name,common_name,inat_id) VALUES ('species','Passer domesticus','House Sparrow',999)"
        ).lastrowid
        db.conn.execute("UPDATE keywords SET taxon_id=? WHERE name='House Sparrow'", (sparrow,))
    return client, db, pid, [
        {"species": "Northern Cardinal", "taxon_id": cardinal, "photo_id": 1},
        {"species": "House Sparrow", "taxon_id": sparrow, "photo_id": 2},
    ]


def test_inat_prepare_all_saves_winner_and_single_photo_review_without_upload(tmp_path, monkeypatch):
    import publication

    client, db, pid, rows = _inat_batch(tmp_path, monkeypatch)
    url = "/api/jobs/prepare-inat?trip=1"
    response = client.post(url, json={"entries": rows})
    job = wait_for_job_via_client(client, response.json["job_id"])
    assert job["status"] == "completed", job
    assert job["result"]["ready"] == job["result"]["needs_review"] == 1
    assert job["progress"]["current"] == job["progress"]["total"] == 2
    assert "token" not in str(job["result"])
    assert _cardinal_status(client)["inat"] == pid
    entries = client.get("/api/life-list?trip=1").json["species"]
    held = next(e for e in entries if e["species"] == "House Sparrow")["preparation"]
    assert held["state"] == "review" and held["retry"] is False
    assert held["problem"].startswith("The only photo did not pass Vireo's photo check.")
    assert not db.species_curation.get_highlights()
    assert not db.get_photo_edit_recipe(pid)
    assert not db.inat.get_submissions([1, 2, pid])

    def unexpected_work(*args, **kwargs):
        pytest.fail("A prepared species should be skipped and other species should stay outside the batch")

    monkeypatch.setattr(publication.Publication, "prepare_recommendation", unexpected_work)
    response = client.post(url, json={"entries": rows[:1]})
    again = wait_for_job_via_client(client, response.json["job_id"])
    assert again["status"] == "completed" and again["result"]["ready"] == 1
    db.close()


def test_crop_rule_rechecks_only_affected_challenger_and_reuses_other_species(tmp_path, monkeypatch):
    import photo_preparation
    import publication
    import site_selections

    client, db, alternate, rows = _inat_batch(tmp_path, monkeypatch)
    crop = dict(x=.25, y=.25, w=.5, h=.5)
    whole = dict(x=0., y=0., w=1., h=1.)
    bird = dict(x=.4, y=.4, w=.2, h=.2)
    with db.transaction():
        for pid, box in [(1, whole), (2, bird), (alternate, whole)]:
            db.detections.save(pid, [{"box": box, "confidence": .95, "category": "animal"}], detector_model="test")
            if pid != alternate:
                db.set_photo_edit_recipe(pid, {"crop": crop})
        db.conn.execute("UPDATE photos SET quality_score=.5 WHERE id=?", (alternate,))

    measured = []

    def measure(self, photo, folder, box, recipe, mask, eye):
        measured.append(photo["id"])
        visible = .25 if box == whole and recipe else 1.
        score = 1. if photo["id"] == 1 else .4
        return publication.Appearance(score, 500, 0, visible), None

    def prepare():
        response = client.post("/api/jobs/prepare-inat?trip=1", json={"entries": rows})
        job = wait_for_job_via_client(client, response.json["job_id"])
        assert job["status"] == "completed" and job["result"]["ready"] == 2

    monkeypatch.setattr(publication.Publication, "_measure", measure)
    monkeypatch.setattr(publication.Publication, "_focus", lambda *args: None)
    with monkeypatch.context() as old:
        old.setattr(site_selections, "_SELECTION_VERSION", 3)
        old.setattr(publication, "framed_subject", lambda box, recipe: box)
        prepare()
        assert _cardinal_status(client)["inat"] == alternate

    # Older files only recorded catalog inputs on the comparison itself.
    cache = publication.preparation_status(db, client.application.config["THUMB_CACHE_DIR"])
    for path in cache.root.glob("*.json"):
        data = photo_preparation._read(path)
        for measurement in data["photos"].values():
            measurement.pop("catalog", None)
        path.write_text(json.dumps({"content": data, "checksum": site_selections._digest(data)}))

    # Isolate the crop rule from later changes to automatic exposure.
    monkeypatch.setattr(site_selections, "_SELECTION_VERSION", 4)
    measured.clear()
    entries = client.get("/api/life-list?trip=1&photos_per_species=1").json["species"]
    status = {e["species"]: e["preparation"] for e in entries}
    assert status["House Sparrow"]["state"] == "ready"  # saved crop, localized bird
    assert status["Northern Cardinal"]["state"] == "changed"
    assert "saved crop" in status["Northern Cardinal"]["reason"]
    assert not measured
    prepare()
    assert measured == [1]  # the other whole-frame detection has no saved crop
    assert _cardinal_status(client)["inat"] == 1
    prepare()
    assert measured == [1]
    db.close()


def test_ready_preparation_keeps_offline_status_of_its_photos(tmp_path, monkeypatch):
    # A saved comparison stays ready after a drive is unplugged. Its preview
    # records must still say which photos are offline so they open read-only.
    import photo_preparation

    entry = {"species": "Northern Cardinal", "taxon_id": 7}
    photos = [
        {"id": 1, "filename": "a.jpg", "offline": True},
        {"id": 2, "filename": "b.jpg", "offline": False},
        {"id": 3, "filename": "c.jpg"},
    ]
    group = {"ids": [1, 2, 3], "taxon": 7, "highlights": False,
             "result": {"primary": 1, "inat": 2}}
    data = {"groups": {photo_preparation._scope(entry, photos): group}}
    cache = object.__new__(photo_preparation.PreparationCache)
    cache.root = tmp_path
    monkeypatch.setattr(photo_preparation, "_read", lambda path: data)
    monkeypatch.setattr(photo_preparation.PreparationCache, "_change_reason", lambda *args: None)
    status = cache.status(entry, photos)
    assert {p["id"]: p["offline"] for p in status["photos"]} == {1: True, 2: False}


def test_crop_change_does_not_trust_a_measurement_replaced_by_another_trip():
    from photo_preparation import _comparison_render, _saved_crop_change

    crop = {"crop": dict(x=.2, y=.2, w=.6, h=.6)}
    group = {"inputs": {"1": "original"}}
    row = {"render": {"box": dict(x=.4, y=.4, w=.2, h=.2)}}
    data = {"photos": {"1": row}, "groups": {"all": group, "trip": {"inputs": {"1": "edited"}}}}
    assert _saved_crop_change(_comparison_render(data, group, "1"), crop)
    row["catalog"] = "edited"
    assert _saved_crop_change(_comparison_render(data, group, "1"), crop)
    row["catalog"] = "original"
    assert not _saved_crop_change(_comparison_render(data, group, "1"), crop)
    row.pop("render")
    assert _saved_crop_change(_comparison_render(data, group, "1"), crop)
    assert not _saved_crop_change(None, None)


@pytest.mark.parametrize("recipe", [None, {"rotation": 90}])
def test_a_render_change_also_drops_the_review_evidence_measured_on_it(recipe):
    from photo_preparation import PreparationCache, _crop_change
    from publication_quality import REVIEW_EVIDENCE
    from representative_quality import EVIDENCE_VERSION
    from site_selections import _digest

    evidence = f"{REVIEW_EVIDENCE}{EVIDENCE_VERSION}-Aves"
    cache = object.__new__(PreparationCache)
    cache.settings, cache.previous = "new", {"old": (_crop_change,)}
    cache.inputs, cache.stamps, cache.hits = {}, {}, set()
    cache.records = {"1": {"stamp": _digest(("old", "catalog", "source")), "sample": "kept",
                           "render": {"override": None}, evidence: {"evidence": {}}}}
    cache.register(1, "catalog", "source", recipe)
    assert cache.get(1, "sample") == "kept"
    for kind in ("render", evidence):
        assert (cache.get(1, kind) is not None) == bool(recipe)


@pytest.mark.parametrize("version", [5, 6, 7, 8, 9])
def test_ranking_change_invalidates_older_publication_results(tmp_path, monkeypatch, version):
    import site_selections

    client, db, pid, taxon, _ = _competing_frames(tmp_path, monkeypatch)
    with monkeypatch.context() as old:
        old.setattr(site_selections, "_SELECTION_VERSION", version)
        assert _prepare_cardinal(client, taxon)["photo_id"] == pid
    assert "selection rules" in _cardinal_status(client)["reason"]
    assert _prepare_cardinal(client, taxon)["photo_id"] == pid
    assert _cardinal_status(client)["state"] == "ready"
    db.close()


def test_preparation_rejects_unknown_versions_and_changed_inputs(tmp_path, monkeypatch):
    import site_selections

    client, db, pid, taxon, _ = _competing_frames(tmp_path, monkeypatch)
    assert _prepare_cardinal(client, taxon)["photo_id"] == pid
    assert _cardinal_status(client)["state"] == "ready"
    with monkeypatch.context() as changed:
        changed.setattr(site_selections, "_SELECTION_VERSION", site_selections._SELECTION_VERSION + 1)
        assert "selection rules" in _cardinal_status(client)["reason"]
    with monkeypatch.context() as changed:
        changed.setattr(site_selections, "EDIT_MATH_VERSION", -1)
        assert "settings" in _cardinal_status(client)["reason"]
    with db.transaction():
        db.set_photo_edit_recipe(pid, {"rotation": 90})
    assert "edits" in _cardinal_status(client)["reason"]
    with db.transaction():
        db.conn.execute("UPDATE photos SET flag='flagged' WHERE id=1")
    assert "ranking" in _cardinal_status(client)["reason"]
    db.close()


@pytest.mark.parametrize(("version", "current", "reason"), [
    (4, 6, "exposure"), (5, 6, "background noise"), (10, 11, "exposure"), (11, 12, "exposure"),
    (12, 13, "noise"), (14, 15, "crops"),
])
def test_render_change_rechecks_automatic_choices_and_preserves_saved_edits(tmp_path, monkeypatch, version, current, reason):
    import publication
    import site_selections

    client, db, pid, taxon, _ = _competing_frames(tmp_path, monkeypatch)
    with db.transaction():
        db.set_photo_edit_recipe(1, {"rotation": 90})
    with monkeypatch.context() as old:
        old.setattr(site_selections, "_SELECTION_VERSION", version)
        assert _automatic_publish(client, tmp_path / "before")["status"] == "completed"
    # Isolate render-only upgrades from ranking changes between versions.
    monkeypatch.setattr(site_selections, "_SELECTION_VERSION", current)
    assert reason in _cardinal_status(client)["reason"]
    rendered = []
    original = publication.Publication._best_render

    def record(self, candidate, *args):
        rendered.append(candidate.pid)
        return original(self, candidate, *args)

    monkeypatch.setattr(publication.Publication, "_best_render", record)
    assert _automatic_publish(client, tmp_path / "after")["status"] == "completed"
    assert pid in rendered and 1 not in rendered
    assert _cardinal_status(client)["state"] == "ready"
    rendered.clear()
    assert _prepare_cardinal(client, taxon)["photo_id"] == pid
    assert not rendered
    db.close()


def test_inat_review_offers_a_pick_that_fails_the_photo_check(tmp_path, monkeypatch):
    client, db, _, rows = _inat_batch(tmp_path, monkeypatch)
    with db.transaction():
        db.conn.execute("UPDATE photos SET flag='flagged' WHERE id=2")
    result = wait_for_job_via_client(client, client.post("/api/jobs/prepare-inat?trip=1", json={
        **rows[1], "login": "birder"}).json["job_id"])["result"]
    # The pick ends the search, so it is offered for review instead of nothing.
    assert result["ok"] and result["photo_id"] == 2 and result["publication_token"]
    rec = result["recommendation"]
    assert (rec["state"], rec["primary"], rec["inat"], rec["retry"]) == ("review", 2, 2, False)
    assert rec["problem"].startswith("Your pick sparrow.jpg did not pass Vireo's photo check: ")
    assert [p["id"] for p in rec["photos"]] == [2]
    entries = client.get("/api/life-list?trip=1").json["species"]
    saved = next(e for e in entries if e["species"] == "House Sparrow")["preparation"]
    assert saved["problem"] == rec["problem"] and [p["id"] for p in saved["photos"]] == [2]
    assert not db.inat.get_submissions([2])
    db.close()


def test_quality_problem_names_the_first_failed_check():
    from publication import Version, _quality_problem
    from publication_quality import Appearance

    def problem(recipe=None, **values):
        look = Appearance(**{"score": .5, "detail": 100., "clipping": 0., "visible": 1., **values})
        return _quality_problem(Version(look, recipe, False))

    assert problem(visible=.277, score=.1, recipe={"crop": {"x": 0, "y": 0, "w": .5, "h": .5}}) == (
        "only 28% of its saved animal region is inside your crop")
    assert problem(visible=.5) == "only 50% of its saved animal region is inside the frame"
    assert problem(clipping=.7, detail=1.) == "70% of the animal is pure white or pure black"
    assert problem(detail=10.) == "the animal shows too little fine detail"
    assert problem(score=.2) == "the animal scored 20 out of 100, and Vireo needs 32"


def test_inat_prepare_all_keeps_view_and_date_filters_and_continues_after_stale_row(tmp_path, monkeypatch):
    client, db, pid, rows = _inat_batch(tmp_path, monkeypatch)
    source = {"view": {"version": 1, "source": {"kind": "library"},
                       "rules": [{"field": "photo_ids", "value": [pid, 2]}]}}
    rows[0]["photo_id"] = pid
    url = "/api/jobs/prepare-inat?trip=1&date_to=2024-01-31"
    response = client.post(url, json={"library_source": source, "entries": rows[::-1]})
    job = wait_for_job_via_client(client, response.json["job_id"])
    assert job["status"] == "failed" and job["result"]["failed"] == job["result"]["ready"] == 1
    assert "House Sparrow" in job["result"]["errors"][0]
    scoped = client.post("/api/life-list?trip=1&date_to=2024-01-31", json={"library_source": source}).json
    assert scoped["species"][0]["preparation"]["inat"] == pid
    assert _cardinal_status(client) == {"state": "new", "count": 1}
    entries = client.get("/api/life-list?trip=1").json["species"]
    assert "preparation" not in next(e for e in entries if e["species"] == "House Sparrow")
    for invalid in (None, [], [None], [rows[0]] * 2, [{**rows[0], "photo_id": True}]):
        assert client.post(url, json={"entries": invalid}).status_code == 400
    assert client.post(url, json={"entries": rows, "library_source": None}).status_code == 400
    assert client.post("/api/jobs/prepare-inat", json={"entries": rows}).status_code == 400
    db.close()


def test_inat_prepare_all_cancellation_keeps_completed_species(tmp_path, monkeypatch):
    import publication

    client, db, pid, rows = _inat_batch(tmp_path, monkeypatch)
    entered, release = threading.Event(), threading.Event()
    original = publication.Publication.prepare_recommendation

    def wait_on_second(self, entry, **kwargs):
        if entry["taxon_id"] == rows[1]["taxon_id"]:
            entered.set()
            assert release.wait(synchronization_timeout(10))
        return original(self, entry, **kwargs)

    monkeypatch.setattr(publication.Publication, "prepare_recommendation", wait_on_second)
    response = client.post("/api/jobs/prepare-inat?trip=1", json={"entries": rows})
    job_id = response.json["job_id"]
    try:
        assert entered.wait(synchronization_timeout(10))
        assert _cardinal_status(client)["inat"] == pid
        assert client.post(f"/api/jobs/{job_id}/cancel").status_code == 200
    finally:
        release.set()
    job = wait_for_job_via_client(client, job_id)
    assert job["status"] == "cancelled"
    assert _cardinal_status(client)["inat"] == pid
    entries = client.get("/api/life-list?trip=1").json["species"]
    assert "preparation" not in next(e for e in entries if e["species"] == "House Sparrow")
    db.close()


def test_site_preparation_reuses_measurements_in_inat_and_respects_scope(tmp_path, monkeypatch):
    import publication

    client, db, pid, taxon, _ = _competing_frames(tmp_path, monkeypatch)
    assert not _cardinal_status(client)
    site = tmp_path / "published"
    assert _automatic_publish(client, site)["status"] == "completed"
    rec = _cardinal_status(client)
    assert rec["state"] == "ready" and rec["primary"] == rec["inat"] == pid
    assert rec["photos"][0]["filename"] == "alternate.jpg"
    assert not _cardinal_status(client, "&date_to=2024-01-15")
    assert "preparation" not in (site / "data/life-list.json").read_text()
    assert "preparation" not in client.get("/api/life-list").get_json()["species"][0]
    pre = client.post("/api/jobs/publish-site/preflight", json={"auto_prepare": True}).get_json()["preparation"]
    assert (pre["ready"], pre["pending"], pre["review"]) == (1, 0, 1)

    def no_decode(*args, **kwargs):
        pytest.fail("unchanged photos must not be opened again")

    with monkeypatch.context() as patch:
        for method in ("_probe", "native_focus", "load_export_image", "load_image"):
            patch.setattr(publication, method, no_decode)
        result = _prepare_cardinal(client, taxon)
        assert result["photo_id"] == pid and result["preparation"]["measurements_reused"] == 2
        assert result["preparation"]["inspected"] == 0
        headers = {"X-Vireo-Publication": result["publication_token"]}
        preview = client.get(f"/api/inat/prepare/{pid}", headers=headers)
        assert preview.get_json()["publication_recipe"]["crop"]
        assert not _prepare_cardinal(client, taxon, "&date_to=2024-01-15")["ok"]
        assert _cardinal_status(client, "&date_to=2024-01-15")["state"] == "review"
        assert _cardinal_status(client)["state"] == "ready"

    db.set_photo_edit_recipe(pid, {"rotation": 90})
    db.commit()
    assert _cardinal_status(client)["state"] == "changed"
    db.close()


def test_inat_first_then_website_reranks_without_decoding_finalists(tmp_path, monkeypatch):
    import publication

    client, db, pid, taxon, _ = _competing_frames(tmp_path, monkeypatch)
    assert _prepare_cardinal(client, taxon)["photo_id"] == pid
    original = publication.Publication._best_render

    def checked(self, candidate, *args):
        assert candidate.pid not in (pid, 1)
        return original(self, candidate, *args)

    monkeypatch.setattr(publication.Publication, "_best_render", checked)
    result = _automatic_publish(client, tmp_path / "site")
    assert result["status"] == "completed", result
    assert result["result"]["preparation"]["measurements_reused"] == 2
    assert result["result"]["preparation"]["inspected"] == 0
    assert not db.species_curation.get_highlights()
    db.close()


def test_highlights_preparation_covers_the_full_row_and_returns_scoped_status(tmp_path, monkeypatch):
    client, db, pid, _, _ = _competing_frames(tmp_path, monkeypatch)
    query = "?scope=workspace&view=cards&preparation=1&limit_per_bucket=1"

    def row():
        data = client.get("/api/highlights" + query).get_json()
        return next(b for b in data["buckets"] if b["species"] == "Northern Cardinal")

    first = row()
    assert "preparation" not in first and first["has_more"]
    args = {"species": first["species"], "photo_id": first["card_rows"][0][0]}
    response = client.post("/api/jobs/prepare-highlights" + query, json=args)
    job = wait_for_job_via_client(client, response.get_json()["job_id"])
    assert job["status"] == "completed", job
    assert job["result"]["preparation"]["compared"] == 2
    assert row()["preparation"]["primary"] == pid
    assert _cardinal_status(client)["primary"] == pid
    assert not db.species_curation.get_highlights()
    assert not db.get_photo_edit_recipe(pid)
    db.close()


def test_distinct_recommendations_keep_their_own_edits_on_review(tmp_path, monkeypatch):
    import publication

    client, db, pid, taxon, _ = _competing_frames(tmp_path, monkeypatch)
    crops = {1: dict(x=.1, y=.1, w=.8, h=.8), pid: dict(x=.2, y=.2, w=.6, h=.6)}

    def render(self, candidate, *args):
        score, identification = (.97, .45) if candidate.pid == 1 else (.50, .98)
        appearance = publication.Appearance(score, 500, 0, 1, identification_score=identification)
        return publication.Version(appearance, {"crop": crops[candidate.pid]}, True)

    monkeypatch.setattr(publication.Publication, "_best_render", render)
    monkeypatch.setattr(publication.Publication, "_focus", lambda *args: None)
    first = _prepare_cardinal(client, taxon)["recommendation"]
    assert (first["primary"], first["inat"]) == (1, pid)
    saved = _cardinal_status(client)
    assert saved["reason"] == first["reason"] and "points higher" in saved["reason"]
    assert all("token" not in p for p in saved["photos"])

    def no_render(*args):
        pytest.fail("review should reuse both prepared versions")

    monkeypatch.setattr(publication.Publication, "_best_render", no_render)
    review = _prepare_cardinal(client, taxon)
    assert review["photo_id"] == pid
    choices = {p["id"]: p["token"] for p in review["recommendation"]["photos"]}
    assert set(choices) == set(crops)
    for photo_id, token in choices.items():
        headers = {"X-Vireo-Publication": token}
        preview = client.get(f"/api/inat/prepare/{photo_id}", headers=headers)
        assert preview.get_json()["publication_recipe"]["crop"] == crops[photo_id]
    db.close()


def test_highlight_keeps_default_and_offers_checked_alternative_on_reopen(tmp_path, monkeypatch):
    import publication
    from highlights_payload import build_life_list_payload

    _, db, pid, taxon, _ = _competing_frames(tmp_path, monkeypatch)
    [entry] = build_life_list_payload(db, taxon_id=taxon, trip={})["species"]
    leader = next(p for p in entry["photos"] if p["id"] == 1)
    leader.update(is_highlighted=True, highlight_rank=1)
    entry["best_decision"] = {"agent_selected": True}

    def render(self, candidate, *args):
        score = .80 if candidate.pid == 1 else .82
        look = publication.Appearance(score, 500, 0, 1, identification_score=.45 if candidate.pid == 1 else .95)
        return publication.Version(look, None, False)

    monkeypatch.setattr(publication.Publication, "_best_render", render)
    monkeypatch.setattr(publication.Publication, "_focus", lambda *args: None)
    for _ in range(2):
        run = publication.Publication(db, tmp_path, db.effective_config(), cache_dir=tmp_path)
        result = run.prepare_for_review(entry, life=True)
        assert result["photo_id"] == 1
        rec = result["recommendation"]
        assert rec["primary"] == rec["inat"] == 1
        assert rec["alternative"] == pid
        assert {p["id"] for p in rec["photos"] if p["token"]} == {1, pid}
        saved = run.prepared.status(entry, entry["photos"])
        assert {p["id"] for p in saved["photos"]} == {1, pid}
        assert all("token" not in p for p in saved["photos"])
    db.close()


def _trip_selection(tmp_path, monkeypatch):
    app, db, _ = _seed_publish_app(tmp_path, monkeypatch)
    with db.transaction():
        db.conn.execute("INSERT INTO taxa(id, name, rank) VALUES (901, 'Cardinalis cardinalis', 'species')")
        db.conn.execute("UPDATE keywords SET taxon_id=901 WHERE name='Northern Cardinal'")
        db.conn.execute("""INSERT INTO photo_keywords(photo_id,keyword_id)
                           SELECT 2,id FROM keywords WHERE name='Northern Cardinal'""")
        db.conn.execute("""INSERT INTO photo_keywords(photo_id,keyword_id)
                           SELECT 3,id FROM keywords WHERE name='Northern Cardinal'""")
        db.conn.execute("UPDATE photos SET flag='flagged' WHERE id=2")
    from services import species_choices
    with db.transaction():
        species_choices.choose_best(db, "Northern Cardinal", 3)
    source = {"catalog": db.library.catalog(), "view": {"version": 1, "source": {"kind": "library"},
              "rules": [{"field": "photo_ids", "value": [1, 2]}]}}
    return app.test_client(), db, source


@pytest.mark.parametrize("auto", [False, True])
def test_one_photo_per_confirmed_species_matches_trip_export_and_both_pages(tmp_path, monkeypatch, auto):
    import publication

    client, db, source = _trip_selection(tmp_path, monkeypatch)
    recipe = {"crop": {"x": 0.25, "y": 0, "w": 0.5, "h": 1}}
    assert client.put("/api/photos/2/edit-recipe", json={"recipe": recipe}).status_code == 200
    query = dict(scope="workspace", library_view=json.dumps(source), view="selection",
                 species_only=1, confirmation="confirmed", per_species=1)
    ids = client.get("/api/highlights", query_string=query).json["photo_ids"]
    assert ids == [2]
    manifest = client.post("/api/library/preview", json={**source, "action": "export", "selection": ids}).json
    assert manifest["token"] and manifest["count"] == 1
    assert client.get("/api/highlights", query_string={**query, "per_species": 0}).json["photo_ids"] == [2, 1]
    dest = tmp_path / "site"
    request = dict(library_source=source, species_preset="life", photos_per_species=1, include_highlights=True,
                   include_life_list=True, cover_choices=True, auto_prepare=auto, destination=str(dest))
    def no_reranking(*args, **kwargs):
        pytest.fail("A species selection must never be ranked again during publication")
    monkeypatch.setattr(publication.Publication, "choose", no_reranking)
    for checklist, gallery in [(True, False), (False, True), (True, True)]:
        pre = client.post("/api/jobs/publish-site/preflight", json={**request, "include_life_list": checklist,
                                                                    "include_highlights": gallery}).json
        assert pre["life_list_species"] == int(checklist)
        assert pre["highlight_buckets"] == int(gallery)
        assert pre["image_count"] == 1 and [c["id"] for c in pre["covers"]] == ids
    start = {**request, "source_token": pre["source_token"], "selection_token": pre["selection_token"]}
    run = client.post("/api/jobs/publish-site", json=start)
    job = wait_for_job_via_client(client, run.json["job_id"])
    assert job["status"] == "completed" and job["result"]["exported_images"] == 1, job
    life = json.loads((dest / "data/life-list.json").read_text())["species"][0]
    gallery = json.loads((dest / "data/highlights.json").read_text())["buckets"][0]
    assert life["best"]["id"] == gallery["photos"][0]["id"] == 2
    assert life["first_seen"].startswith("2024-01-15") and life["last_seen"].startswith("2024-02-01")
    with Image.open(dest / life["best"]["image"]) as image:
        assert image.size == (450, 900)
    assert db.get_photo_edit_recipe(2)["crop"] == recipe["crop"]
    assert client.get("/api/website/sites").json["sites"][0]["settings"]["species_preset"] == "life"
    db.close()


def test_disputed_label_is_settled_in_the_preview_and_the_site_matches_it(tmp_path, monkeypatch):
    client, db, source = _trip_selection(tmp_path, monkeypatch)
    for pid, name in ((2, "Blue Jay"), (1, "Northern Cardinal")):
        [region] = db.detections.save(pid, [{"box": dict(x=.3, y=.3, w=.3, h=.3), "confidence": .9,
                                             "category": "animal"}], "megadetector-v6")
        for model in ("one", "two"):
            db.predictions.add(region, name, .95, model)
    db.commit()
    dest = tmp_path / "settled"
    body = dict(library_source=source, species_preset="life", photos_per_species=1, include_highlights=True,
                cover_choices=True, destination=str(dest))
    pre = client.post("/api/jobs/publish-site/preflight", json=body).json
    assert [c["id"] for c in pre["covers"]] == [1]
    [changed] = pre["label_checks"]["changed"]
    assert "Northern Cardinal" in changed and "disagree with the label" in changed
    assert pre["label_checks"]["kept"] == []
    run = client.post("/api/jobs/publish-site", json={
        **body, "source_token": pre["source_token"], "selection_token": pre["selection_token"]})
    job = wait_for_job_via_client(client, run.json["job_id"])
    assert job["status"] == "completed", job
    assert json.loads((dest / "data/life-list.json").read_text())["species"][0]["best"]["id"] == 1
    db.close()


def test_label_checks_stay_in_the_job_result_without_automatic_edits(tmp_path, monkeypatch):
    client, db, source = _trip_selection(tmp_path, monkeypatch)
    [region] = db.detections.save(2, [{"box": dict(x=.3, y=.3, w=.3, h=.3), "confidence": .9,
                                       "category": "animal"}], "megadetector-v6")
    for model in ("one", "two"):
        db.predictions.add(region, "Blue Jay", .95, model)
    db.commit()
    body = dict(library_source=source, species_preset="life", photos_per_species=0, auto_prepare=False,
                destination=str(tmp_path / "all"))
    pre = client.post("/api/jobs/publish-site/preflight", json=body).json
    [kept] = pre["label_checks"]["kept"]
    assert "Northern Cardinal" in kept
    run = client.post("/api/jobs/publish-site", json={
        **body, "source_token": pre["source_token"], "selection_token": pre["selection_token"]})
    job = wait_for_job_via_client(client, run.json["job_id"])
    assert job["status"] == "completed", job
    assert job["result"]["label_checks"] == {"changed": [], "kept": [kept]}
    db.close()


def test_changed_species_selection_stops_publish_before_writing(tmp_path, monkeypatch):
    from services import species_choices

    client, db, source = _trip_selection(tmp_path, monkeypatch)
    dest = tmp_path / "stale"
    body = dict(library_source=source, species_preset="life", destination=str(dest))
    pre = client.post("/api/jobs/publish-site/preflight", json=body).json
    with db.transaction():
        species_choices.choose_best(db, "Northern Cardinal", 1)
    run = client.post("/api/jobs/publish-site", json={
        **body, "source_token": pre["source_token"], "selection_token": pre["selection_token"]})
    job = wait_for_job_via_client(client, run.json["job_id"])
    assert job["status"] == "failed" and "choices changed" in str(job)
    assert not (dest / "index.html").exists()
    db.close()


def test_trip_automatic_edits_apply_to_the_selected_file_once(tmp_path, monkeypatch):
    import publication

    client, db, source = _trip_selection(tmp_path, monkeypatch)
    rendered = []

    def render(self, candidate, *args):
        rendered.append(candidate.pid)
        crop = {"x": 0, "y": 0.25, "w": 1, "h": 0.5}
        return publication.Version(publication.Appearance(.9, 500, 0, 1), {"crop": crop}, True)

    monkeypatch.setattr(publication.Publication, "_best_render", render)
    dest = tmp_path / "automatic"
    body = dict(library_source=source, species_preset="life", photos_per_species=1,
                include_highlights=True, auto_prepare=True, destination=str(dest))
    pre = client.post("/api/jobs/publish-site/preflight", json=body).json
    assert pre["preparation"] == {"without_edits": 1}
    start = {**body, "source_token": pre["source_token"], "selection_token": pre["selection_token"]}
    run = client.post("/api/jobs/publish-site", json=start)
    job = wait_for_job_via_client(client, run.json["job_id"])
    assert job["status"] == "completed", job
    assert job["result"]["preparation"]["automatic_edits"] == 1
    assert rendered == [2] and not db.get_photo_edit_recipe(2)
    item = json.loads((dest / "data/life-list.json").read_text())["species"][0]
    with Image.open(dest / item["best"]["image"]) as image:
        assert image.size == (900, 450)
    db.close()


@pytest.mark.parametrize("available", [True, False])
def test_a_disputed_label_is_listed_but_a_missing_photo_stops_the_site(tmp_path, monkeypatch, available):
    import publication
    import publication_species

    client, db, source = _trip_selection(tmp_path, monkeypatch)
    conflict = publication_species.SubjectCheck(conflict="another animal is the main subject")
    monkeypatch.setattr(publication_species.WebsiteSubjects, "_check", lambda *args: conflict)
    monkeypatch.setattr(publication.Publication, "_best_render", lambda *args: publication.Version(
        publication.Appearance(.9, 500, 0, 1), None, False))
    if not available:
        monkeypatch.setattr(publication.Publication, "explicit", lambda *args: None)
    dest = tmp_path / "conflict"
    body = dict(library_source=source, species_preset="life", auto_prepare=True, destination=str(dest))
    pre = client.post("/api/jobs/publish-site/preflight", json=body).json
    run = client.post("/api/jobs/publish-site", json={
        **body, "source_token": pre["source_token"], "selection_token": pre["selection_token"]})
    job = wait_for_job_via_client(client, run.json["job_id"])
    assert (dest / "index.html").exists() is available
    if available:
        assert job["status"] == "completed", job
        assert "another animal is the main subject" in str(job["result"])
    else:
        assert job["status"] == "failed", job
        [problem] = job["result"]["errors"]
        assert problem in job["errors"] and "is unavailable" in problem
    db.close()


@pytest.mark.parametrize("preset, expected", [
    ("life", (1, 1, 0, 1)),
    ("highlights", (1, 2, 1, 3)),
    ("portfolio", (1, 1, 0, 1)),
    ("unknown", (0, 0, 1, 1)),
])
def test_shared_website_presets_only_count_confirmed_species(tmp_path, monkeypatch, preset, expected):
    from services import species_choices

    app, db, _ = _seed_publish_app(tmp_path, monkeypatch)
    with db.transaction():
        db.conn.execute("INSERT INTO taxa(id, name, rank) VALUES (901, 'Cardinalis cardinalis', 'species')")
        db.conn.execute("UPDATE keywords SET taxon_id=901 WHERE name='Northern Cardinal'")
        species_choices.choose_best(db, "Northern Cardinal", 1)
    body = dict(species_preset=preset, photos_per_species=0, include_highlights=True, include_life_list=True)
    pre = app.test_client().post("/api/jobs/publish-site/preflight", json=body)
    assert pre.status_code == 200
    assert tuple(pre.json[k] for k in (
        "life_list_species", "highlight_buckets", "unidentified_photos", "image_count",
    )) == expected
    db.close()


def test_merged_taxon_aliases_keep_every_selected_photo_in_the_checklist(tmp_path, monkeypatch):
    from highlights_payload import species_site_payloads

    app, db, _ = _seed_publish_app(tmp_path, monkeypatch)
    with db.transaction():
        db.conn.execute("INSERT INTO taxa(id, name, rank) VALUES (901, 'Cardinalis cardinalis', 'species')")
        db.conn.execute("UPDATE keywords SET taxon_id=901 WHERE name='Northern Cardinal'")
    alias = db.keywords.add("Cardinalis cardinalis", is_species=True)
    db.conn.execute("UPDATE keywords SET taxon_id=901 WHERE id=?", (alias,))
    keyword_tagging.tag_photo(db, 3, alias)
    db.commit()
    db.conn.commit()
    options = dict(species_preset="highlights", photos_per_species=1,
                   include_highlights=True, include_life_list=True)
    checklist, gallery = species_site_payloads(db, options)
    chosen = {p["id"] for b in gallery["buckets"] if b["taxon_id"] == 901 for p in b["photos"]}
    cardinal, = [s for s in checklist["species"] if s["taxon_id"] == 901]
    assert len(chosen) == 2
    assert {p["id"] for p in cardinal["photos"]} == chosen
    assert cardinal["has_more"] is False
    db.close()


def test_portfolio_checklist_keeps_dates_of_every_confirmed_sighting(tmp_path, monkeypatch):
    from highlights_payload import species_site_payloads
    from services import species_choices

    app, db, _ = _seed_publish_app(tmp_path, monkeypatch)
    with db.transaction():
        db.conn.execute("INSERT INTO taxa(id, name, rank) VALUES (901, 'Cardinalis cardinalis', 'species')")
        db.conn.execute("UPDATE keywords SET taxon_id=901 WHERE name='Northern Cardinal'")
    keyword_tagging.tag_photo(db, 3, db.keywords.add("Northern Cardinal", is_species=True))
    db.commit()
    db.conn.commit()
    with db.transaction():
        species_choices.choose_best(db, "Northern Cardinal", 3)
    options = dict(species_preset="portfolio", photos_per_species=1,
                   include_highlights=True, include_life_list=True)
    checklist, _ = species_site_payloads(db, options)
    cardinal, = [s for s in checklist["species"] if s["taxon_id"] == 901]
    assert [p["id"] for p in cardinal["photos"]] == [3]
    assert cardinal["first_seen"].startswith("2024-01-15")
    assert cardinal["last_seen"].startswith("2024-03-01")
    db.close()


def test_trip_export_preset_writes_one_edited_jpeg_with_selected_metadata(tmp_path, monkeypatch):
    from metadata import exiftool_available, extract_metadata

    if not exiftool_available():
        pytest.skip("ExifTool is not available")
    client, db, source = _trip_selection(tmp_path, monkeypatch)
    with db.transaction():
        db.conn.execute("UPDATE photos SET latitude=-33.86, longitude=-117.25 WHERE id=2")
    recipe = {"crop": {"x": 0.25, "y": 0, "w": 0.5, "h": 1}}
    assert client.put("/api/photos/2/edit-recipe", json={"recipe": recipe}).status_code == 200
    dest = tmp_path / "trip"
    settings = {"destination": str(dest), "format": "jpg", "metadata_fields": ["location", "species"]}
    assert client.post("/api/export/presets", json={"name": "Trip", "settings": settings}).status_code == 200
    saved = client.get("/api/export/presets").json["presets"][0]["settings"]
    query = dict(scope="workspace", library_view=json.dumps(source), view="selection",
                 species_only=1, confirmation="confirmed", per_species=1)
    selected = client.get("/api/highlights", query_string=query).json
    manifest = client.post("/api/library/preview", json={
        **source, "action": "export", "selection": selected["photo_ids"],
    }).json
    body = {**saved, "library_manifest": manifest["token"]}
    assert client.post("/api/jobs/export/preflight", json=body).status_code == 200
    run = client.post("/api/jobs/export", json=body)
    job = wait_for_job_via_client(client, run.json["job_id"])
    assert job["status"] == "completed", job
    jpeg, = dest.glob("*.jpg")
    assert jpeg.name == "sparrow.jpg"
    with Image.open(jpeg) as image:
        assert image.size == (450, 900)
    metadata = extract_metadata([str(jpeg)])[str(jpeg)]
    assert metadata["Composite"]["GPSPosition"] == "-33.86 -117.25"
    db.close()


@pytest.mark.parametrize("checklist,gallery", [(1, 3), (3, 1), (1, 0), (0, 1)])
def test_separate_website_limits_share_ranking_within_the_source(tmp_path, monkeypatch, checklist, gallery):
    client, db, source = _trip_selection(tmp_path, monkeypatch)
    dest = tmp_path / "site"
    body = dict(library_source=source, species_preset="life", photos_per_species=checklist, destination=str(dest),
                limit_per_bucket=gallery, include_life_list=True, include_highlights=True, cover_choices=True)
    response = client.post("/api/jobs/publish-site/preflight", json=body)
    assert response.status_code == 200, response.json
    plan = response.json
    assert plan["checklist_photos"] == (1 if checklist == 1 else 2)
    assert plan["gallery_photos"] == (1 if gallery == 1 else 2)
    assert plan["image_count"] == 2
    assert {p["id"] for p in plan["covers"]} == {1, 2}
    if checklist == 1 and gallery == 3:
        run = client.post("/api/jobs/publish-site", json={
            **body, "source_token": plan["source_token"], "selection_token": plan["selection_token"]})
        job = wait_for_job_via_client(client, run.json["job_id"])
        assert job["status"] == "completed", job
        life = json.loads((dest / "data/life-list.json").read_text())["species"][0]
        bucket = json.loads((dest / "data/highlights.json").read_text())["buckets"][0]
        assert life["best"]["id"] == 2
        assert [p["id"] for p in bucket["photos"]] == [2, 1]
    db.close()


def test_gallery_limit_applies_to_each_unconfirmed_row(monkeypatch):
    import highlights_payload as payload

    rows = {"buckets": [], "undecided": [{"photos": [{"id": 1}, {"id": 2}]}],
            "unidentified": {"photos": [{"id": 3}, {"id": 4}]}}
    monkeypatch.setattr(payload, "ranked_highlights", lambda *args, **kwargs: rows)
    monkeypatch.setattr(payload, "with_undecided_split", lambda data: data)
    _, other = payload.selected_species_photos(None, None, None, other_limit=1)
    assert [p["id"] for p in other] == [1, 3]
    _, other = payload.selected_species_photos(None, None, None, other_limit=1, always={1, 2, 4})
    assert [p["id"] for p in other] == [1, 2, 3, 4]


def _collection(db, name, ids, visual=None):
    with db.transaction():
        return db.collections.add(name, json.dumps([{"field": "photo_ids", "value": ids}]), visual)


@pytest.mark.parametrize("checklist,gallery", [(1, 3), (3, 1), (0, 1), (1, 0)])
def test_front_page_additions_survive_separate_section_limits(tmp_path, monkeypatch, checklist, gallery):
    client, db, source = _trip_selection(tmp_path, monkeypatch)
    favorites = _collection(db, "Favorites", [1])
    body = dict(library_source=source, species_preset="life", photos_per_species=checklist,
                limit_per_bucket=gallery, include_life_list=True, include_highlights=True,
                front_page_collection=favorites)
    plan = client.post("/api/jobs/publish-site/preflight", json=body).json
    assert plan["front_page"]["shown"] == 1
    assert plan["checklist_photos"] == plan["gallery_photos"] == plan["image_count"] == 2
    db.close()


def test_front_page_shows_a_collection_beside_the_photos_per_species(tmp_path, monkeypatch):
    client, db, source = _trip_selection(tmp_path, monkeypatch)
    # Photo 2 leads its species, so photo 1 is published only for the front page.
    favorites = _collection(db, "Favorites", [1])
    dest = tmp_path / "site"
    body = dict(library_source=source, species_preset="life", photos_per_species=1, auto_prepare=False,
                front_page_collection=favorites, destination=str(dest))
    pre = client.post("/api/jobs/publish-site/preflight", json=body).json
    assert pre["front_page"] == {"name": "Favorites", "shown": 1, "left_out": 0}
    assert pre["image_count"] == 2 and pre["life_list_species"] == 1
    without = client.post("/api/jobs/publish-site/preflight", json={**body, "front_page_collection": None}).json
    assert "front_page" not in without and without["image_count"] == 1

    run = client.post("/api/jobs/publish-site", json={
        **body, "source_token": pre["source_token"], "selection_token": pre["selection_token"]})
    job = wait_for_job_via_client(client, run.json["job_id"])
    assert job["status"] == "completed", job
    entry = json.loads((dest / "data/life-list.json").read_text())["species"][0]
    assert [p["id"] for p in entry["photos"]] == [2, 1]  # the species keeps its own lead
    index = (dest / "index.html").read_text(encoding="utf-8")
    assert entry["photos"][1]["image"] in index.split("<h2>Favorites</h2>", 1)[1]
    assert not (dest / "highlights.html").exists()
    listed = client.get("/api/website/sites").json
    assert listed["sites"][0]["settings"]["front_page_collection"] == favorites
    assert {"id": favorites, "name": "Favorites"} in listed["collections"]
    db.close()


def test_front_page_counts_chosen_photos_the_selection_leaves_out(tmp_path, monkeypatch):
    client, db, source = _trip_selection(tmp_path, monkeypatch)
    others = [r[0] for r in db.conn.execute("SELECT id FROM photos WHERE id NOT IN (1, 2) ORDER BY id LIMIT 1")]
    assert others
    favorites = _collection(db, "Favorites", [2, *others])
    pre = client.post("/api/jobs/publish-site/preflight", json=dict(
        library_source=source, species_preset="life", front_page_collection=favorites)).json
    assert pre["front_page"] == {"name": "Favorites", "shown": 1, "left_out": 1}
    db.close()


def test_front_page_refuses_a_collection_it_cannot_show(tmp_path, monkeypatch):
    from services import site_front_page

    client, db, source = _trip_selection(tmp_path, monkeypatch)

    def error(**options):
        response = client.post("/api/jobs/publish-site/preflight", json={"library_source": source, **options})
        assert response.status_code == 400
        return response.json["error"]

    assert "no longer exists" in error(species_preset="life", front_page_collection=12345)
    favorites = _collection(db, "Favorites", [1, 2])
    assert "photo selection" in error(front_page_collection=favorites)
    searched = _collection(db, "Sunsets", [1], visual='{"prompt": "sunset"}')
    assert "searches photos by description" in error(species_preset="life", front_page_collection=searched)
    assert searched not in [c["id"] for c in client.get("/api/website/sites").json["collections"]]
    monkeypatch.setattr(site_front_page, "FRONT_PAGE_LIMIT", 1)
    assert "at most 1" in error(species_preset="life", front_page_collection=favorites)
    db.close()


def test_publishing_without_the_gallery_removes_the_page_shared_earlier(tmp_path, monkeypatch):
    client, db, source = _trip_selection(tmp_path, monkeypatch)
    dest = tmp_path / "site"
    body = dict(library_source=source, species_preset="life", photos_per_species=1, auto_prepare=False,
                destination=str(dest))
    for gallery in (True, False):
        request = {**body, "include_highlights": gallery}
        pre = client.post("/api/jobs/publish-site/preflight", json=request).json
        run = client.post("/api/jobs/publish-site", json={
            **request, "source_token": pre["source_token"], "selection_token": pre["selection_token"]})
        assert wait_for_job_via_client(client, run.json["job_id"])["status"] == "completed"
        assert (dest / "highlights.html").exists() is gallery
    db.close()
