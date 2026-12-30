"""Publishing again renders only the photos whose published JPEG would differ."""

import json
import os
import time
from pathlib import Path
from types import SimpleNamespace

import pytest
import site_publish
import website_renders
from PIL import Image
from services import retained_cache
from test_site_publish import _automatic_publish, _competing_frames, _seed_publish_app, _trip_selection
from wait import wait_for_job_via_client
from website_renders import WebsiteRender, WebsiteRenders

RENDER = WebsiteRender(b"full image", (300, 200), b"thumb", (30, 20))


@pytest.fixture
def photo(tmp_path):
    (tmp_path / "heron.jpg").write_bytes(b"original")
    return {"id": 7, "filename": "heron.jpg", "extension": ".jpg", "width": 300, "height": 200, "companion_path": None}


@pytest.fixture
def renders(tmp_path):
    return WebsiteRenders(str(tmp_path / "vireo"))


@pytest.fixture
def rendered(monkeypatch):
    """The filenames publishing renders, as opposed to reusing."""
    names = []
    load = site_publish.load_export_image

    def recorded(photo, *args, **kwargs):
        names.append(photo["filename"])
        return load(photo, *args, **kwargs)

    monkeypatch.setattr(site_publish, "load_export_image", recorded)
    return names


def _publish(client, dest, **options):
    response = client.post("/api/jobs/publish-site", json={
        "destination": str(dest), "include_highlights": True, "max_size": 512, **options})
    assert response.status_code == 200, response.json
    return wait_for_job_via_client(client, response.json["job_id"])


def _files(dest):
    return {path.relative_to(dest): path.read_bytes() for path in dest.rglob("*.jpg")}


def test_a_render_is_returned_as_it_was_kept(renders, photo, tmp_path):
    key = renders.key(photo, str(tmp_path), None, None, (512, 88))
    assert renders.load(7, key) is None
    renders.save(7, key, RENDER)
    assert renders.load(7, key) == RENDER
    assert renders.report() == {"reused_images": 1, "unsaved_images": 0}
    assert renders.known_ids() == {7}


def test_the_key_covers_everything_that_changes_the_pixels(renders, photo, tmp_path, monkeypatch):
    def key(photo=photo, recipe=None, exif=None, output=(512, 88)):
        return renders.key(photo, str(tmp_path), recipe, exif, output)

    local = {"version": 1, "local": {"mask": {"ref": "0123456789ab", "source_digest": "d" * 12},
                                      "background_denoise": 20}}
    keys = [key(), key(output=(512, 80)), key(recipe={"version": 1, "rotation": 90}), key(exif='{"ISO": 100}'),
            key(photo={**photo, "lens": "500mm"}), key(recipe=local)]
    mask = tmp_path / "vireo/edit-masks/7.0123456789ab.png"
    mask.parent.mkdir(parents=True)
    mask.write_bytes(b"mask")
    keys.append(key(recipe=local))
    monkeypatch.setattr(website_renders, "EDIT_MATH_VERSION", -1)
    keys.append(key())
    monkeypatch.undo()
    (tmp_path / "heron.jpg").write_bytes(b"another original")
    keys.append(key())
    assert len(set(keys)) == len(keys)


def test_a_reconnected_drive_and_a_dropped_working_copy_keep_the_key(renders, photo, tmp_path, monkeypatch):
    before = renders.key(photo, str(tmp_path), None, None, ())
    stat = os.stat

    def another_mount(path, *args, **kwargs):
        real = stat(path, *args, **kwargs)
        return SimpleNamespace(st_size=real.st_size, st_mtime_ns=real.st_mtime_ns, st_dev=real.st_dev + 1)

    monkeypatch.setattr(website_renders.os, "stat", another_mount)
    after = renders.key({**photo, "working_copy_path": "working/7.jpg"}, str(tmp_path), None, None, ())
    monkeypatch.undo()
    assert before == after


def test_an_original_that_cannot_be_read_has_no_key(renders, photo, tmp_path):
    (tmp_path / "heron.jpg").unlink()
    assert renders.key(photo, str(tmp_path), None, None, ()) is None
    assert renders.key(photo, "", None, None, ()) is None


@pytest.mark.parametrize("damage", [b"", b"{}\n", b"not json\nbody", None])
def test_a_damaged_render_is_made_again(renders, photo, tmp_path, damage):
    key = renders.key(photo, str(tmp_path), None, None, ())
    renders.save(7, key, RENDER)
    path, = Path(renders.root).iterdir()
    path.write_bytes(path.read_bytes()[:-1] if damage is None else damage)
    assert renders.load(7, key) is None
    assert renders.reused == 0


@pytest.mark.parametrize("problem", ["full disk", "write error"])
def test_publishing_goes_on_when_a_render_cannot_be_kept(tmp_path, monkeypatch, problem):
    app, db, _ = _seed_publish_app(tmp_path, monkeypatch)
    if problem == "full disk":
        monkeypatch.setattr(website_renders.shutil, "disk_usage", lambda path: SimpleNamespace(free=1024))
    else:
        def refuse(*args):
            raise OSError("read-only")

        monkeypatch.setattr(website_renders, "atomic_write_bytes", refuse)
    job = _publish(app.test_client(), tmp_path / "site")
    assert job["status"] == "completed", job
    assert job["result"]["exported_images"] == job["result"]["unsaved_images"] == 3
    assert not WebsiteRenders(str(tmp_path / "vireo")).known_ids()
    db.close()


def test_publishing_again_renders_only_the_edited_photo(tmp_path, monkeypatch, rendered):
    app, db, meta = _seed_publish_app(tmp_path, monkeypatch)
    client = app.test_client()
    first = _publish(client, tmp_path / "first")
    assert sorted(rendered) == ["cardinal.jpg", "mystery.jpg", "sparrow.jpg"]
    assert first["result"]["reused_images"] == 0 and "unchanged" not in first["summary"]
    rendered.clear()
    # Another folder, title and set of pages use the same JPEGs.
    second = _publish(client, tmp_path / "second", site_title="Marsh birds")
    assert rendered == [] and second["result"]["reused_images"] == 3
    assert "0 newly rendered and 3 unchanged" in second["summary"]
    assert _files(tmp_path / "second") == _files(tmp_path / "first")
    data = [json.loads((tmp_path / site / "data/life-list.json").read_text())["species"] for site in ("first", "second")]
    assert data[0] == data[1]
    with db.transaction():
        db.edits.set_photo_recipe(meta["p1"], {"crop": {"x": 0, "y": 0, "w": .5, "h": 1}})
    edited = _publish(client, tmp_path / "second")
    assert rendered == ["cardinal.jpg"] and edited["result"]["reused_images"] == 2
    rendered.clear()
    _publish(client, tmp_path / "second", quality=70)
    assert len(rendered) == 3
    db.close()


def test_a_failed_publish_keeps_the_photos_it_finished(tmp_path, monkeypatch, rendered):
    app, db, _ = _seed_publish_app(tmp_path, monkeypatch)
    client = app.test_client()
    with monkeypatch.context() as broken:
        def fail(*args, **kwargs):
            raise OSError("The drive was ejected")

        broken.setattr(site_publish, "_write_pages", fail)
        assert _publish(client, tmp_path / "site")["status"] == "failed"
    assert len(rendered) == 3 and not (tmp_path / "site/index.html").exists()
    rendered.clear()
    job = _publish(client, tmp_path / "site")
    assert job["status"] == "completed" and rendered == []
    db.close()


def test_an_edit_applied_to_the_camera_jpeg_is_rendered_again(tmp_path, monkeypatch, rendered):
    app, db, _ = _seed_publish_app(tmp_path, monkeypatch)
    monkeypatch.setattr(site_publish, "used_camera_jpeg", lambda img: True)
    for _ in range(2):
        rendered.clear()
        job = _publish(app.test_client(), tmp_path / "site")
        assert len(rendered) == 3 and job["result"]["camera_jpeg_count"] == 3
    db.close()


def _change_once(monkeypatch, change):
    """Call ``change`` after the first attempt has rendered every photo."""
    write = site_publish._write_site_data
    calls = []

    def changing(*args, **kwargs):
        result = write(*args, **kwargs)
        calls.append(1)
        if len(calls) == 1:
            change()
        return result

    monkeypatch.setattr(site_publish, "_write_site_data", changing)
    return calls


def _trip_publish(client, source, dest):
    body = dict(library_source=source, species_preset="life", photos_per_species=1, include_highlights=True,
                auto_prepare=True, destination=str(dest))
    pre = client.post("/api/jobs/publish-site/preflight", json=body).json
    run = client.post("/api/jobs/publish-site", json={
        **body, "source_token": pre["source_token"], "selection_token": pre["selection_token"]})
    return wait_for_job_via_client(client, run.json["job_id"])


@pytest.fixture
def trip(tmp_path, monkeypatch):
    import publication

    client, db, source = _trip_selection(tmp_path, monkeypatch)
    monkeypatch.setattr(publication.Publication, "_best_render", lambda *args: publication.Version(
        publication.Appearance(.9, 500, 0, 1), None, False))
    yield client, db, source
    db.close()


def test_a_photo_edited_while_publishing_is_published_with_its_new_edit(tmp_path, monkeypatch, trip):
    client, _, source = trip
    recipe = {"crop": {"x": .25, "y": 0, "w": .5, "h": 1}}

    def edit():
        assert client.put("/api/photos/2/edit-recipe", json={"recipe": recipe}).status_code == 200

    calls = _change_once(monkeypatch, edit)
    dest = tmp_path / "site"
    job = _trip_publish(client, source, dest)
    assert job["status"] == "completed", job
    assert len(calls) == 2 and job["result"]["updated_photos"] == ["sparrow.jpg"]
    best = json.loads((dest / "data/life-list.json").read_text())["species"][0]["best"]
    with Image.open(dest / best["image"]) as image:
        assert image.size == (450, 900)
    events = client.application._job_runner.get_events(job["id"])
    phases = {e["data"]["phase"] for e in events if e["type"] == "progress"}
    assert {"Publishing website", "Updating 1 changed photo · Publishing website"} <= phases


def test_a_photo_rejected_while_publishing_stops_the_site_and_is_named(tmp_path, monkeypatch, trip):
    client, db, source = trip

    def reject():
        assert client.post("/api/batch/flag", json={"photo_ids": [2], "flag": "rejected"}).status_code == 200

    _change_once(monkeypatch, reject)
    job = _trip_publish(client, source, tmp_path / "site")
    assert job["status"] == "failed", job
    assert "Photos changed while publishing (sparrow.jpg)." in job["errors"][0]
    assert not (tmp_path / "site/index.html").exists()


def test_a_photo_whose_drive_disconnects_while_publishing_stops_the_site(tmp_path, monkeypatch, trip):
    client, _, source = trip
    calls = _change_once(monkeypatch, (tmp_path / "photos/sparrow.jpg").unlink)
    job = _trip_publish(client, source, tmp_path / "site")
    assert job["status"] == "failed" and len(calls) == 1
    assert "can no longer reach the original of sparrow.jpg" in job["error"]
    assert not (tmp_path / "site/index.html").exists()


def test_only_the_changed_photo_is_compared_and_rendered_again(tmp_path, monkeypatch, rendered):
    client, db, pid, _, source = _competing_frames(tmp_path, monkeypatch)
    with Image.open(source) as image:
        image.resize((900, 900)).save(source.with_name("sparrow.jpg"))

    def replace():
        with Image.open(source) as image:
            image.convert("L").convert("RGB").save(source, quality=60)

    _change_once(monkeypatch, replace)
    job = _automatic_publish(client, tmp_path / "site")
    assert job["status"] == "completed", job
    assert rendered.count("alternate.jpg") == 2 and rendered.count("sparrow.jpg") == 1
    assert job["result"]["updated_photos"] == ["alternate.jpg"]
    assert any("alternate.jpg" in line for line in job["result_details"])
    db.close()


def test_storage_counts_ages_out_and_deletes_website_renders(tmp_path):
    from preview_cache import cleanup_cached_files_for_deleted_photos
    from storage_breakdown import describe_auxiliary_storage

    thumbs = tmp_path / "vireo/thumbnails"
    config = {"THUMB_CACHE_DIR": str(thumbs), "COMPUTATION_CACHE_DIR": str(tmp_path / "computation"),
              "retained_cache_max_mb": 1024, "retained_cache_max_age_days": 30}
    renders = WebsiteRenders(str(tmp_path / "vireo"))
    for pid in (7, 70):
        renders.save(pid, "a" * 64, RENDER)
    root = Path(renders.root)
    kept = {entry["type"]: entry for entry in retained_cache.summary(config)}["website"]
    assert kept["count"] == 2 and kept["clearable"] and not kept["has_other_files"]
    assert describe_auxiliary_storage(str(root), str(tmp_path / "vireo.db"))[0] == "Website photo renders"
    cleanup_cached_files_for_deleted_photos(str(thumbs), [{"photo_id": 7}], vireo_dir=str(tmp_path / "vireo"))
    assert renders.known_ids() == {70}
    # Nothing vouches for the original, and none is needed: it is only rendered again.
    result = retained_cache.cleanup(config, [], now=time.time() + 31 * 86400)
    assert result["deleted"] == 1 and result["ok"] and not list(root.iterdir())
