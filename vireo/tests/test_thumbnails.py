import contextlib
import os
import sys
from unittest.mock import MagicMock

from library_setup import unlink_library_folders

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

import pytest
from PIL import Image
from services import photo_ingest, workspace_folders


def _make_jpeg(path, w=200, h=150):
    Image.new("RGB", (w, h), (100, 100, 100)).save(str(path), "JPEG", quality=85)


def test_generate_thumbnail_creates_jpeg(tmp_path):
    """generate_thumbnail creates a JPEG thumbnail file."""
    from thumbnails import generate_thumbnail

    src = str(tmp_path / "source.jpg")
    Image.new('RGB', (2000, 1500), color='red').save(src)

    cache_dir = str(tmp_path / "thumbs")
    os.makedirs(cache_dir)

    result = generate_thumbnail(1, src, cache_dir)
    assert result is not None
    assert os.path.exists(result)

    # Verify it's a valid JPEG
    with Image.open(result) as img:
        assert img.format == 'JPEG'
        assert max(img.size) <= 400


def test_generate_thumbnail_bounds_non_crop_recipe_load(tmp_path, monkeypatch):
    import thumbnails
    from thumbnails import generate_thumbnail

    src = str(tmp_path / "source.jpg")
    Image.new("RGB", (2000, 1500), color="red").save(src)

    cache_dir = str(tmp_path / "thumbs")
    os.makedirs(cache_dir)
    original_load_image = thumbnails.load_image
    seen_max_sizes = []

    def tracking_load_image(file_path, max_size=1024):
        seen_max_sizes.append(max_size)
        return original_load_image(file_path, max_size=max_size)

    monkeypatch.setattr(thumbnails, "load_image", tracking_load_image)

    result = generate_thumbnail(1, src, cache_dir, recipe={"rotation": 90})

    assert result is not None
    assert seen_max_sizes == [400]


def test_generate_thumbnail_forwards_raw_decode(tmp_path, monkeypatch):
    """generate_thumbnail must forward raw_decode to load_image so an
    edited RAW thumbnail demosaics with highlight preservation. Without
    the override, the EDIT_MATH_VERSION cache purge would regenerate the
    thumb through the default JPEG-first decode and diverge from the
    preview / export pipeline.
    """
    import thumbnails
    from image_loader import RAW_DECODE_PRESERVE_HIGHLIGHTS
    from thumbnails import generate_thumbnail

    src = str(tmp_path / "source.jpg")
    Image.new("RGB", (400, 300), color="red").save(src)
    cache_dir = str(tmp_path / "thumbs")
    os.makedirs(cache_dir)

    seen_raw_decode = []
    original_load_image = thumbnails.load_image

    def tracking_load_image(file_path, max_size=1024, raw_decode=None):
        seen_raw_decode.append(raw_decode)
        return original_load_image(file_path, max_size=max_size)

    monkeypatch.setattr(thumbnails, "load_image", tracking_load_image)

    # Caller passes raw_decode through.
    result = generate_thumbnail(
        1, src, cache_dir, raw_decode=RAW_DECODE_PRESERVE_HIGHLIGHTS,
    )
    assert result is not None
    assert seen_raw_decode == [RAW_DECODE_PRESERVE_HIGHLIGHTS]

    # Caller omits raw_decode → load_image gets its default.
    seen_raw_decode.clear()
    os.remove(result)
    assert generate_thumbnail(1, src, cache_dir) is not None
    assert seen_raw_decode == [None]


def test_recipe_source_path_uses_exif_oriented_dimensions(tmp_path):
    import json

    import pipeline_job
    import render_source
    import thumbnails

    folder = tmp_path / "photos"
    folder.mkdir()
    original = folder / "portrait.jpg"
    Image.new("RGB", (600, 400), color="red").save(original)

    vireo_dir = tmp_path / "vireo"
    working_dir = vireo_dir / "working"
    working_dir.mkdir(parents=True)
    working = working_dir / "1.jpg"
    Image.new("RGB", (400, 400), color="blue").save(working)

    photo = {
        "id": 1,
        "folder_id": 10,
        "filename": "portrait.jpg",
        "working_copy_path": "working/1.jpg",
        "companion_path": None,
        "width": 600,
        "height": 400,
        "exif_data": json.dumps({"EXIF": {"Orientation": 6}}),
    }
    folders = {10: str(folder)}
    recipe = {"crop": {"x": 0.0, "y": 0.0, "w": 0.5, "h": 1.0}}

    # thumbnails / pipeline source selection both delegate to the shared
    # resolver, which returns just the path here.
    assert thumbnails._recipe_source_path(
        photo, recipe, 500, str(vireo_dir), folders,
    ) == str(original)
    assert pipeline_job._recipe_render_source(
        photo, recipe, 500, str(vireo_dir), folders,
    ) == str(original)

    exif = Image.Exif()
    exif[274] = 6
    oriented_working = working_dir / "2.jpg"
    Image.new("RGB", (600, 400), color="blue").save(oriented_working, exif=exif)

    # Orientation-aware render-size check lives in render_source now.
    assert render_source.path_satisfies_recipe_render(
        str(oriented_working), photo, recipe, 500,
    )


def test_generate_thumbnail_skips_existing(tmp_path):
    """generate_thumbnail skips if thumbnail already exists."""
    from thumbnails import generate_thumbnail

    src = str(tmp_path / "source.jpg")
    Image.new('RGB', (200, 100)).save(src)

    cache_dir = str(tmp_path / "thumbs")
    os.makedirs(cache_dir)

    # Create first
    path1 = generate_thumbnail(1, src, cache_dir)
    mtime1 = os.path.getmtime(path1)

    # Should skip and return existing path
    path2 = generate_thumbnail(1, src, cache_dir)
    mtime2 = os.path.getmtime(path2)
    assert path1 == path2
    assert mtime1 == mtime2


def test_get_thumb_path_returns_none_if_missing(tmp_path):
    """get_thumb_path returns None if thumbnail doesn't exist."""
    from thumbnails import get_thumb_path

    cache_dir = str(tmp_path / "thumbs")
    os.makedirs(cache_dir)

    assert get_thumb_path(999, cache_dir) is None


def test_get_thumb_path_returns_path_if_exists(tmp_path):
    """get_thumb_path returns the path if thumbnail exists."""
    from thumbnails import generate_thumbnail, get_thumb_path

    src = str(tmp_path / "source.jpg")
    Image.new('RGB', (200, 100)).save(src)

    cache_dir = str(tmp_path / "thumbs")
    os.makedirs(cache_dir)
    generate_thumbnail(42, src, cache_dir)

    result = get_thumb_path(42, cache_dir)
    assert result is not None
    assert os.path.exists(result)


def test_generate_all_uses_working_copy(tmp_path):
    """generate_all falls back to the working copy of a RAW whose original is gone."""
    from db import Database
    from thumbnails import generate_all

    vireo_dir = tmp_path / "vireo"
    working_dir = vireo_dir / "working"
    working_dir.mkdir(parents=True)
    thumb_dir = vireo_dir / "thumbnails"

    # Create a working copy (simulating extracted JPEG)
    wc = working_dir / "1.jpg"
    Image.new("RGB", (4096, 2731), color=(0, 255, 0)).save(str(wc), "JPEG")

    db = Database(str(vireo_dir / "test.db"))
    folder_id = workspace_folders.add_folder(db, "/fake/photos")
    photo_id = photo_ingest.add_photo(db, folder_id, "test.nef", ".nef", 1000, 1.0)
    db.conn.execute(
        "UPDATE photos SET working_copy_path=? WHERE id=?",
        ("working/1.jpg", photo_id),
    )
    db.conn.commit()

    generate_all(db, str(thumb_dir), vireo_dir=str(vireo_dir))

    assert os.path.exists(os.path.join(str(thumb_dir), f"{photo_id}.jpg"))


def test_generate_all_routes_through_canonical_helper(tmp_path, monkeypatch):
    """generate_all calls get_canonical_image_path to resolve the source."""
    import thumbnails
    from db import Database

    # Fixture: one photo with no working copy
    folder = tmp_path / "photos"
    folder.mkdir()
    src = folder / "a.jpg"
    _make_jpeg(src)

    vireo_dir = tmp_path / "vireo"
    vireo_dir.mkdir()
    db = Database(str(vireo_dir / "test.db"))
    fid = workspace_folders.add_folder(db, str(folder))
    photo_ingest.add_photo(
        db, fid, "a.jpg", ".jpg",
        file_size=os.path.getsize(src),
        file_mtime=os.path.getmtime(src),
        width=200, height=150,
    )

    # Source resolution routes through render_source (shared by thumbnails,
    # app, pipeline and export); patch it there.
    import render_source
    mock_helper = MagicMock(return_value=str(src))
    monkeypatch.setattr(render_source, "get_canonical_image_path", mock_helper)

    thumb_dir = vireo_dir / "thumbs"
    thumbnails.generate_all(db, str(thumb_dir), vireo_dir=str(vireo_dir))

    assert mock_helper.called, \
        "generate_all should route source-path resolution through get_canonical_image_path"


def test_generate_all_retries_edited_raw_thumbnail_with_companion(
    tmp_path, monkeypatch,
):
    """Standalone thumbnail generation should mirror app/pipeline fallback.

    Edited RAW thumbnails try the RAW first for highlight preservation. If that
    decode fails, a usable sidecar JPEG should still generate the grid thumb and
    stamp the source failure marker for later source selection.
    """
    import thumbnails
    from db import Database

    photos_dir = tmp_path / "photos"
    photos_dir.mkdir()
    raw_path = photos_dir / "source.NEF"
    raw_path.write_bytes(b"unsupported raw")
    companion_path = photos_dir / "source.jpg"
    Image.new("RGB", (800, 600), "green").save(companion_path, "JPEG")

    vireo_dir = tmp_path / "vireo"
    vireo_dir.mkdir()
    db = Database(str(vireo_dir / "test.db"))
    folder_id = workspace_folders.add_folder(db, str(photos_dir), name="photos")
    photo_id = photo_ingest.add_photo(
        db, folder_id,
        "source.NEF",
        ".nef",
        file_size=raw_path.stat().st_size,
        file_mtime=1234.0,
        width=800,
        height=600,
    )
    db.conn.execute(
        "UPDATE photos SET companion_path='source.jpg' WHERE id=?",
        (photo_id,),
    )
    db.conn.commit()
    db.set_photo_edit_recipe(photo_id, {"rotation": 90})
    db.commit()

    loaded_paths = []
    original_load_image = thumbnails.load_image

    def tracking_load_image(file_path, max_size=1024, **kwargs):
        loaded_paths.append(str(file_path))
        if str(file_path).lower().endswith(".nef"):
            return None
        return original_load_image(file_path, max_size=max_size, **kwargs)

    monkeypatch.setattr(thumbnails, "load_image", tracking_load_image)

    thumb_dir = vireo_dir / "thumbs"
    result = thumbnails.generate_all(db, str(thumb_dir), vireo_dir=str(vireo_dir))

    assert result["generated"] == 1
    assert result["failed"] == 0
    assert loaded_paths[0] == str(raw_path)
    assert loaded_paths[1] == str(companion_path)
    assert os.path.exists(thumb_dir / f"{photo_id}.jpg")
    row = db.conn.execute(
        "SELECT working_copy_failed_source FROM photos WHERE id=?",
        (photo_id,),
    ).fetchone()
    assert row["working_copy_failed_source"] == "source"


def test_generate_all_retries_when_raw_thumbnail_short_edge_is_smaller(
    tmp_path, monkeypatch,
):
    import thumbnails
    from db import Database

    photos_dir = tmp_path / "photos"
    photos_dir.mkdir()
    raw_path = photos_dir / "source.NEF"
    raw_path.write_bytes(b"unsupported raw")
    companion_path = photos_dir / "source.jpg"
    Image.new("RGB", (6000, 4000), "green").save(companion_path, "JPEG")

    vireo_dir = tmp_path / "vireo"
    vireo_dir.mkdir()
    db = Database(str(vireo_dir / "test.db"))
    folder_id = workspace_folders.add_folder(db, str(photos_dir), name="photos")
    photo_id = photo_ingest.add_photo(
        db, folder_id,
        "source.NEF",
        ".nef",
        file_size=raw_path.stat().st_size,
        file_mtime=1234.0,
        width=6000,
        height=4000,
    )
    db.conn.execute(
        "UPDATE photos SET companion_path='source.jpg' WHERE id=?",
        (photo_id,),
    )
    db.conn.commit()
    db.set_photo_edit_recipe(photo_id, {"rotation": 90})
    db.commit()

    loaded_paths = []
    original_load_image = thumbnails.load_image

    def tracking_load_image(file_path, max_size=1024, **kwargs):
        loaded_paths.append(str(file_path))
        if str(file_path).lower().endswith(".nef"):
            return Image.new("RGB", (400, 225), "red")
        return original_load_image(file_path, max_size=max_size, **kwargs)

    monkeypatch.setattr(thumbnails, "load_image", tracking_load_image)

    thumb_dir = vireo_dir / "thumbs"
    result = thumbnails.generate_all(db, str(thumb_dir), vireo_dir=str(vireo_dir))

    assert result["generated"] == 1
    assert result["failed"] == 0
    assert loaded_paths == [str(raw_path), str(companion_path)]
    with Image.open(thumb_dir / f"{photo_id}.jpg") as img:
        assert img.size == (267, 400)


def test_offline_thumbnail_job_can_be_cancelled_before_decoding(client_with_photo, monkeypatch, photo_share):
    import thumbnails
    from wait import wait_for_job_via_client

    app, db, pid = client_with_photo
    client = app.test_client()
    render = MagicMock()
    monkeypatch.setattr(thumbnails, "generate_thumbnail", render)
    photo_share.online = False
    job_id = client.post("/api/jobs/thumbnails").json["job_id"]
    paused = wait_for_job_via_client(client, job_id, terminal={"paused", "completed", "failed"})
    assert paused["status"] == "paused", paused
    assert "/share" in paused["progress"]["pause_reason"]
    assert paused["progress"]["total"] == 1
    assert client.post(f"/api/jobs/{job_id}/resume").status_code == 200
    again = wait_for_job_via_client(client, job_id, terminal={"paused", "completed", "failed"})
    assert again["status"] == "paused", again
    assert client.post(f"/api/jobs/{job_id}/cancel").status_code == 200
    assert wait_for_job_via_client(client, job_id)["status"] == "cancelled"
    render.assert_not_called()
    assert db.photos.get(pid)["thumb_path"] is None


@pytest.mark.parametrize("cause", ["offline drive", "pause during the cache check"])
def test_transfer_runs_while_a_thumbnail_job_waits(client_with_photo, photo_share, monkeypatch, tmp_path, cause):
    """The job waits with no photo path in hand, then finds the moved photo."""
    import thumbnails
    from wait import wait_for_job_via_client, wait_for_job_via_runner

    app, db, pid = client_with_photo
    client, runner = app.test_client(), app._job_runner
    if cause == "offline drive":
        photo_share.online = False
    else:
        check = thumbnails._photos_needing_thumbnails

        def pause_first(*args):
            monkeypatch.setattr(thumbnails, "_photos_needing_thumbnails", check)
            assert runner.pause_job(next(j["id"] for j in runner.list_jobs() if j["type"] == "thumbnails"))
            return check(*args)

        monkeypatch.setattr(thumbnails, "_photos_needing_thumbnails", pause_first)
    job_id = client.post("/api/jobs/thumbnails").json["job_id"]
    paused = wait_for_job_via_client(client, job_id, terminal={"paused", "completed", "failed"})
    assert paused["status"] == "paused", paused
    folder = db.conn.execute("SELECT f.id, f.path FROM folders f JOIN photos p ON p.folder_id = f.id").fetchone()
    moved = tmp_path / "nas"

    def send(job):
        os.rename(folder["path"], moved)
        with db.transaction():
            db.conn.execute("UPDATE folders SET path = ? WHERE id = ?", (str(moved), folder["id"]))
        return {"ok": True}

    transfer, *_ = runner.start_singleton(
        "send-to-nas", send, singleton_key="archive", workspace_id=db.catalog_key, exclusive_workspace=True,
    )
    assert wait_for_job_via_runner(runner, transfer)["result"] == {"ok": True}
    photo_share.online = True
    assert client.post(f"/api/jobs/{job_id}/resume").status_code == 200
    job = wait_for_job_via_client(client, job_id)
    assert (job["status"], job["result"]["generated"]) == ("completed", 1), job


def test_offline_original_does_not_pause_a_photo_with_a_usable_working_copy(client_with_photo, photo_share):
    """An edited photo renders from its local working copy during an outage."""
    import thumbnails
    from app_paths import media_root
    from wait import wait_for_job_via_client

    app, db, pid = client_with_photo
    thumb_dir = app.config["THUMB_CACHE_DIR"]
    working_dir = os.path.join(media_root(thumb_dir), "working")
    os.makedirs(working_dir, exist_ok=True)
    Image.new("RGB", (800, 600), (20, 180, 20)).save(os.path.join(working_dir, f"{pid}.jpg"), "JPEG")
    with db.transaction():
        db.conn.execute("UPDATE photos SET working_copy_path=? WHERE id=?", (f"working/{pid}.jpg", pid))
    db.set_photo_edit_recipe(pid, {"rotation": 90})
    db.commit()

    photo_share.online = False
    client = app.test_client()
    job_id = client.post("/api/jobs/thumbnails").json["job_id"]
    job = wait_for_job_via_client(client, job_id, terminal={"paused", "completed", "failed"})
    assert job["status"] == "completed", job
    assert job["result"]["generated"] == 1
    assert thumbnails.get_thumb_path(pid, thumb_dir)


def test_resume_looks_past_a_probe_wedged_on_the_old_mount(client_with_photo, monkeypatch):
    import threading

    import volume_reachability
    from wait import wait_for_job_via_client

    app, db, pid = client_with_photo
    client = app.test_client()
    wedged = threading.Event()
    calls = []

    def classify(root):
        calls.append(root)
        if len(calls) == 1:
            wedged.wait()  # stuck in I/O on the dropped share
            return False
        return True

    monkeypatch.setattr(volume_reachability, "mount_root_candidates_checked", lambda path: (["/share"], True))
    monkeypatch.setattr(volume_reachability, "_classify_generic_root", classify)
    gate = volume_reachability.VolumeReachability(
        probe=lambda root: volume_reachability._probe_root_generic(root, 0.2),
    )
    monkeypatch.setattr(volume_reachability, "photo_sources", gate)
    try:
        job_id = client.post("/api/jobs/thumbnails").json["job_id"]
        paused = wait_for_job_via_client(client, job_id, terminal={"paused", "completed", "failed"})
        assert paused["status"] == "paused", paused
        assert client.post(f"/api/jobs/{job_id}/resume").status_code == 200
        job = wait_for_job_via_client(client, job_id, terminal={"paused", "completed", "failed"})
        assert job["status"] == "completed", job
        assert job["result"]["generated"] == 1
    finally:
        wedged.set()


def test_one_missing_file_on_reachable_share_does_not_pause(client_with_photo, monkeypatch, photo_share):
    from wait import wait_for_job_via_client

    app, db, pid = client_with_photo
    folder_id = db.photos.get(pid)["folder_id"]
    with db.transaction():
        photo_ingest.add_photo(db, folder_id, "missing.jpg", ".jpg", 100, 1.0)
    client = app.test_client()
    job_id = client.post("/api/jobs/thumbnails").json["job_id"]
    job = wait_for_job_via_client(client, job_id, terminal={"paused", "completed", "failed"})
    assert job["result"]["failed"] == 1 and job["result"]["generated"] == 1
    assert job["progress"]["current"] == 2


def test_raw_thumbnail_rechecks_the_share_before_using_a_stand_in(client_with_photo, monkeypatch, photo_share):
    import thumbnails
    from wait import wait_for_job_via_client

    app, db, pid = client_with_photo
    client = app.test_client()
    folder = db.folders.get(db.photos.get(pid)["folder_id"])
    with db.transaction():
        db.conn.execute("UPDATE photos SET filename='test.nef', extension='.nef', working_copy_path=? WHERE id=?",
                        (os.path.join(folder["path"], "test.jpg"), pid))

    def camera(*args, **kwargs):
        photo_share.online = False
        return None

    monkeypatch.setattr(thumbnails, "camera_rendering_source", camera)
    job_id = client.post("/api/jobs/thumbnails").json["job_id"]
    paused = wait_for_job_via_client(client, job_id, terminal={"paused", "completed", "failed"})
    assert paused["status"] == "paused", paused
    assert client.post(f"/api/jobs/{job_id}/cancel").status_code == 200
    assert wait_for_job_via_client(client, job_id)["status"] == "cancelled"
    assert not thumbnails.get_thumb_path(pid, app.config["THUMB_CACHE_DIR"])


def test_generate_all_creates_missing(tmp_path):
    """generate_all generates thumbnails for photos without them."""
    from db import Database
    from thumbnails import generate_all

    db = Database(str(tmp_path / "test.db"))
    fid = workspace_folders.add_folder(db, str(tmp_path), name='root')

    # Create two source images
    for name in ['a.jpg', 'b.jpg']:
        Image.new('RGB', (300, 200)).save(str(tmp_path / name))
        photo_ingest.add_photo(db, folder_id=fid, filename=name, extension='.jpg',
                     file_size=100, file_mtime=1.0)

    cache_dir = str(tmp_path / "thumbs")
    os.makedirs(cache_dir)

    # Need folder path lookup for generate_all
    progress = []
    generate_all(db, cache_dir, progress_callback=lambda c, t: progress.append((c, t)))

    assert len(progress) == 2
    assert os.path.exists(os.path.join(cache_dir, "1.jpg"))
    assert os.path.exists(os.path.join(cache_dir, "2.jpg"))


def test_generate_all_records_thumb_path_in_db(tmp_path):
    """After generate_all, photos.thumb_path must reflect the generated file
    so the dashboard's coverage query (`thumb_path IS NOT NULL`) shows the
    thumbnail as produced. The on-disk JPEG alone is not enough."""
    from db import Database
    from thumbnails import generate_all

    db = Database(str(tmp_path / "test.db"))
    fid = workspace_folders.add_folder(db, str(tmp_path), name='root')
    for name in ['a.jpg', 'b.jpg']:
        Image.new('RGB', (300, 200)).save(str(tmp_path / name))
        photo_ingest.add_photo(db, folder_id=fid, filename=name, extension='.jpg',
                     file_size=100, file_mtime=1.0)

    cache_dir = str(tmp_path / "thumbs")
    os.makedirs(cache_dir)
    generate_all(db, cache_dir)

    rows = db.conn.execute(
        "SELECT id, thumb_path FROM photos ORDER BY id"
    ).fetchall()
    assert all(r["thumb_path"] is not None for r in rows), (
        f"All photos should have thumb_path set; got {[dict(r) for r in rows]}"
    )
    # Stored value should identify the file by photo id, not as a brittle
    # absolute path that breaks if cache_dir moves.
    assert rows[0]["thumb_path"] == "1.jpg"
    assert rows[1]["thumb_path"] == "2.jpg"


def test_generate_all_does_not_record_thumb_path_on_failure(tmp_path, monkeypatch):
    """If generate_thumbnail returns None (failure), thumb_path stays NULL —
    we don't want the dashboard to falsely report coverage."""
    import thumbnails as thumbnails_mod
    from db import Database

    db = Database(str(tmp_path / "test.db"))
    fid = workspace_folders.add_folder(db, str(tmp_path), name='root')
    Image.new('RGB', (300, 200)).save(str(tmp_path / "a.jpg"))
    photo_ingest.add_photo(db, folder_id=fid, filename="a.jpg", extension='.jpg',
                 file_size=100, file_mtime=1.0)

    monkeypatch.setattr(
        thumbnails_mod, "generate_thumbnail",
        lambda photo_id, src, cache_dir, size=400, quality=85,
        recipe=None, **kwargs: None,
    )

    cache_dir = str(tmp_path / "thumbs")
    os.makedirs(cache_dir)
    thumbnails_mod.generate_all(db, cache_dir)

    row = db.conn.execute("SELECT thumb_path FROM photos").fetchone()
    assert row["thumb_path"] is None


def test_generate_thumbnail_accepts_near_full_raw_active_area(tmp_path, monkeypatch):
    import thumbnails as thumbnails_mod

    monkeypatch.setattr(
        thumbnails_mod, "load_image",
        lambda *args, **kwargs: Image.new("RGB", (5392, 3592), "red"),
    )

    result = thumbnails_mod.generate_thumbnail(
        1, str(tmp_path / "photo.NEF"), str(tmp_path / "thumbs"),
        min_source_size=(5408, 3608),
    )

    assert result == str(tmp_path / "thumbs" / "1.jpg")


def test_generate_thumbnail_accepts_unknown_min_source_size(tmp_path, monkeypatch):
    """A photo row missing width/height feeds (0, 0) into min_source_size via
    _scaled_recipe_source_dimensions. The gate must not reject an otherwise-
    successfully-decoded thumbnail just because the expected dims are unknown
    — that regresses legacy/unsupported-RAW libraries with no usable JPEG
    fallback back to permanently thumbnail-less.
    """
    import thumbnails as thumbnails_mod

    monkeypatch.setattr(
        thumbnails_mod, "load_image",
        lambda *args, **kwargs: Image.new("RGB", (800, 600), "red"),
    )

    result = thumbnails_mod.generate_thumbnail(
        1, str(tmp_path / "photo.NEF"), str(tmp_path / "thumbs"),
        min_source_size=(0, 0),
    )

    assert result == str(tmp_path / "thumbs" / "1.jpg")


def test_generate_thumbnail_rejects_truncated_raw_preview(tmp_path, monkeypatch):
    import thumbnails as thumbnails_mod

    monkeypatch.setattr(
        thumbnails_mod, "load_image",
        lambda *args, **kwargs: Image.new("RGB", (6000, 3376), "red"),
    )

    result = thumbnails_mod.generate_thumbnail(
        1, str(tmp_path / "photo.NEF"), str(tmp_path / "thumbs"),
        min_source_size=(6000, 4000),
    )

    assert result is None


def test_generate_all_uses_near_full_working_copy_after_current_raw_failure(
    tmp_path, monkeypatch,
):
    """Edited HE/unsupported RAW thumbnails should fall back to the JPEG copy.

    A Nikon HE* embedded/working JPEG can be a few pixels smaller than the
    RAW's nominal dimensions. Once the RAW source is marked failed for the
    current mtime, the thumbnail path should use that JPEG when it can satisfy
    the cropped render instead of leaving the photo permanently thumbnail-less.
    """
    import thumbnails as thumbnails_mod
    from db import Database

    photos_dir = tmp_path / "photos"
    photos_dir.mkdir()
    raw_path = photos_dir / "bad.NEF"
    raw_path.write_bytes(b"not a decodable raw")

    vireo_dir = tmp_path / "vireo"
    working_dir = vireo_dir / "working"
    working_dir.mkdir(parents=True)
    wc_path = working_dir / "1.jpg"
    Image.new("RGB", (792, 594), color="red").save(wc_path, "JPEG")

    db = Database(str(vireo_dir / "test.db"))
    fid = workspace_folders.add_folder(db, str(photos_dir), name="photos")
    photo_id = photo_ingest.add_photo(
        db, folder_id=fid,
        filename="bad.NEF",
        extension=".nef",
        file_size=raw_path.stat().st_size,
        file_mtime=raw_path.stat().st_mtime,
        width=800,
        height=600,
    )
    file_mtime = db.conn.execute(
        "SELECT file_mtime FROM photos WHERE id=?", (photo_id,),
    ).fetchone()["file_mtime"]
    db.conn.execute(
        """UPDATE photos
           SET working_copy_path=?,
               working_copy_failed_at=datetime('now'),
               working_copy_failed_mtime=?,
               working_copy_failed_source='source'
           WHERE id=?""",
        ("working/1.jpg", file_mtime, photo_id),
    )
    db.conn.commit()
    db.set_photo_edit_recipe(
        photo_id,
        {"crop": {"x": 0, "y": 0, "w": 0.5, "h": 1}},
    )
    db.commit()

    loaded_paths = []
    original_load_image = thumbnails_mod.load_image

    def tracking_load_image(file_path, max_size=1024, **kwargs):
        loaded_paths.append(str(file_path))
        if str(file_path).lower().endswith(".nef"):
            raise AssertionError("batch thumbnail generation retried failed RAW")
        return original_load_image(file_path, max_size=max_size, **kwargs)

    monkeypatch.setattr(thumbnails_mod, "load_image", tracking_load_image)

    result = thumbnails_mod.generate_all(
        db, str(vireo_dir / "thumbnails"), vireo_dir=str(vireo_dir),
    )

    assert result["generated"] == 1
    assert result["failed"] == 0
    assert [os.path.normpath(path) for path in loaded_paths] == [
        os.path.normpath(str(wc_path))
    ]
    row = db.conn.execute(
        "SELECT thumb_path FROM photos WHERE id=?", (photo_id,),
    ).fetchone()
    assert row["thumb_path"] == f"{photo_id}.jpg"


def test_backfill_thumb_paths_sets_path_for_existing_files(tmp_path):
    """Library-wide backfill should mark photos whose thumbnail JPEG exists on
    disk but whose thumb_path is NULL (the dashboard-coverage repair pass)."""
    from db import Database
    from thumbnails import backfill_thumb_paths

    db = Database(str(tmp_path / "test.db"))
    fid = workspace_folders.add_folder(db, str(tmp_path), name='root')
    for name in ['a.jpg', 'b.jpg', 'c.jpg']:
        photo_ingest.add_photo(db, folder_id=fid, filename=name, extension='.jpg',
                     file_size=100, file_mtime=1.0)

    cache_dir = str(tmp_path / "thumbs")
    os.makedirs(cache_dir)
    # Only photos 1 and 3 have on-disk thumbnails.
    Image.new('RGB', (50, 50)).save(str(tmp_path / "thumbs" / "1.jpg"))
    Image.new('RGB', (50, 50)).save(str(tmp_path / "thumbs" / "3.jpg"))

    result = backfill_thumb_paths(db, cache_dir)

    rows = {r["id"]: r["thumb_path"] for r in db.conn.execute(
        "SELECT id, thumb_path FROM photos"
    ).fetchall()}
    assert rows[1] == "1.jpg"
    assert rows[2] is None
    assert rows[3] == "3.jpg"
    assert result["set"] == 2


def test_backfill_thumb_paths_clears_path_for_missing_files(tmp_path):
    """If a photo has thumb_path set but the file is gone (user wiped the
    cache), the backfill should clear the column so the dashboard reflects
    on-disk reality. Otherwise drift persists between disk and DB."""
    from db import Database
    from thumbnails import backfill_thumb_paths

    db = Database(str(tmp_path / "test.db"))
    fid = workspace_folders.add_folder(db, str(tmp_path), name='root')
    photo_ingest.add_photo(db, folder_id=fid, filename="a.jpg", extension='.jpg',
                 file_size=100, file_mtime=1.0)
    # Pretend a previous run set this; the file no longer exists on disk.
    db.conn.execute("UPDATE photos SET thumb_path='1.jpg' WHERE id=1")
    db.conn.commit()

    cache_dir = str(tmp_path / "thumbs")
    os.makedirs(cache_dir)

    result = backfill_thumb_paths(db, cache_dir)

    row = db.conn.execute("SELECT thumb_path FROM photos").fetchone()
    assert row["thumb_path"] is None
    assert result["cleared"] == 1


def test_backfill_thumb_paths_skips_when_already_synced(tmp_path):
    """No-op when every photo's thumb_path matches disk — the steady-state
    case after the first backfill run."""
    from db import Database
    from thumbnails import backfill_thumb_paths

    db = Database(str(tmp_path / "test.db"))
    fid = workspace_folders.add_folder(db, str(tmp_path), name='root')
    photo_ingest.add_photo(db, folder_id=fid, filename="a.jpg", extension='.jpg',
                 file_size=100, file_mtime=1.0)
    db.conn.execute("UPDATE photos SET thumb_path='1.jpg' WHERE id=1")
    db.conn.commit()

    cache_dir = str(tmp_path / "thumbs")
    os.makedirs(cache_dir)
    Image.new('RGB', (50, 50)).save(str(tmp_path / "thumbs" / "1.jpg"))

    result = backfill_thumb_paths(db, cache_dir)
    assert result["set"] == 0
    assert result["cleared"] == 0


# -- Route-level self-heal tests --
#
# The /thumbnails/<id>.jpg route must regenerate on miss instead of
# 404-ing whenever the photo still exists in the DB and the source
# image is readable. A blank card on the encounter grid is a UX
# black-box (CORE_PHILOSOPHY: no black boxes), and the project's
# self-healing-app rule (feedback_self_healing_app.md) says the app
# should detect and repair broken cache state, not surface it.

def _make_app_with_real_photo(tmp_path, monkeypatch, filename="bird.jpg"):
    """Build a Flask app + DB with one real photo whose source file exists.

    Returns (app, db, photo_id, thumb_dir).
    """
    monkeypatch.setenv("HOME", str(tmp_path))
    import config as cfg
    import models
    from app import create_app
    from db import Database

    monkeypatch.setattr(cfg, "CONFIG_PATH", str(tmp_path / "config.json"))
    monkeypatch.setattr(
        models, "DEFAULT_MODELS_DIR", str(tmp_path / "vireo-models"),
    )
    monkeypatch.setattr(
        models, "CONFIG_PATH", str(tmp_path / "models.json"),
    )

    photos_dir = tmp_path / "photos"
    photos_dir.mkdir()
    src = photos_dir / filename
    Image.new("RGB", (800, 600), (180, 90, 40)).save(str(src), "JPEG", quality=85)

    vireo_dir = tmp_path / "vireo"
    vireo_dir.mkdir()
    thumb_dir = vireo_dir / "thumbnails"
    thumb_dir.mkdir()
    db_path = str(vireo_dir / "vireo.db")

    db = Database(db_path)
    ws_id = db.catalog_key
    db.commit()
    db.verify_catalog_key(ws_id)
    fid = workspace_folders.add_folder(db, str(photos_dir), name="photos")
    pid = photo_ingest.add_photo(
        db, folder_id=fid, filename=filename,
        extension=os.path.splitext(filename)[1].lower(),
        file_size=os.path.getsize(src),
        file_mtime=os.path.getmtime(src),
        width=800, height=600,
    )

    app = create_app(
        db_path=db_path, thumb_cache_dir=str(thumb_dir),
        api_token="test-token-123",
    )
    return app, db, pid, str(thumb_dir)


def test_paired_photo_source_selection_defaults_cleanly_to_jpeg_pixels(
    tmp_path, monkeypatch,
):
    """Explicit paired-source requests must return the selected physical
    file at thumbnail, preview, and original sizes without sharing caches.

    The browser defaults paired photos to ``source=jpeg`` and lets the user
    switch to ``source=raw``. Distinct, recognizable colors make a cache-key
    mix-up or accidental RAW fallback immediately visible.
    """
    app, db, pid, thumb_dir = _make_app_with_real_photo(
        tmp_path, monkeypatch, filename="bird.nef",
    )
    folder = db.conn.execute(
        "SELECT path FROM folders WHERE id=(SELECT folder_id FROM photos WHERE id=?)",
        (pid,),
    ).fetchone()["path"]
    companion = os.path.join(folder, "bird.jpg")
    Image.new("RGB", (800, 600), (20, 210, 40)).save(
        companion, "JPEG", quality=95,
    )
    db.conn.execute(
        "UPDATE photos SET companion_path='bird.jpg' WHERE id=?", (pid,),
    )
    db.conn.commit()
    # Catalog edits are authored against RAW coordinates. The JPEG companion
    # is already a developed image and must remain landscape rather than
    # receiving this RAW-only rotation a second time.
    db.set_photo_edit_recipe(pid, {"rotation": 90})
    db.commit()

    import image_loader
    import thumbnails

    real_load = image_loader.load_image
    live_raw = os.path.join(folder, "bird.nef")

    def load_selected(path, max_size=None, **kwargs):
        if str(path).lower().endswith(".nef"):
            if os.path.abspath(path) != os.path.abspath(live_raw):
                with Image.open(path) as cached:
                    return cached.convert("RGB")
            return Image.new("RGB", (800, 600), (210, 25, 35))
        return real_load(path, max_size=max_size, **kwargs)

    monkeypatch.setattr(image_loader, "load_image", load_selected)
    monkeypatch.setattr(thumbnails, "load_image", load_selected)

    def fetch_render(url):
        import io

        """Fetch image pixels and dimensions, closing the response so
        Windows doesn't hold the sent file open (werkzeug's FileWrapper
        keeps the fd until Response.close())."""
        resp = client.get(url)
        try:
            assert resp.status_code == 200
            with Image.open(io.BytesIO(resp.data)) as rendered:
                rgb = rendered.convert("RGB").getpixel(
                    (rendered.width // 2, rendered.height // 2),
                )
                return rgb, rendered.size
        finally:
            resp.close()

    client = app.test_client()
    jpeg_thumb_url = f"/thumbnails/{pid}.jpg?source=jpeg"
    raw_thumb_url = f"/thumbnails/{pid}.jpg?source=raw"
    jpeg_thumb_rgb, jpeg_thumb_size = fetch_render(jpeg_thumb_url)
    raw_thumb_rgb, raw_thumb_size = fetch_render(raw_thumb_url)
    assert jpeg_thumb_rgb[1] > 180
    assert raw_thumb_rgb[0] > 180
    assert jpeg_thumb_size == (400, 300)
    assert raw_thumb_size == (300, 400)
    assert os.path.isfile(os.path.join(thumb_dir, f"{pid}_jpeg.jpg"))
    assert os.path.isfile(os.path.join(thumb_dir, f"{pid}_raw.jpg"))

    jpeg_preview_url = f"/photos/{pid}/preview?size=1920&source=jpeg"
    raw_preview_url = f"/photos/{pid}/preview?size=1920&source=raw"
    jpeg_preview_rgb, jpeg_preview_size = fetch_render(jpeg_preview_url)
    raw_preview_rgb, raw_preview_size = fetch_render(raw_preview_url)
    assert jpeg_preview_rgb[1] > 180
    assert raw_preview_rgb[0] > 180
    assert jpeg_preview_size == (800, 600)
    assert raw_preview_size == (600, 800)
    assert db.caches.preview_get(pid, 1920) is None

    jpeg_original_url = f"/photos/{pid}/original?source=jpeg"
    raw_original_url = f"/photos/{pid}/original?source=raw"
    jpeg_original_rgb, jpeg_original_size = fetch_render(jpeg_original_url)
    raw_original_rgb, raw_original_size = fetch_render(raw_original_url)
    assert jpeg_original_rgb[1] > 180
    assert raw_original_rgb[0] > 180
    assert jpeg_original_size == (800, 600)
    assert raw_original_size == (600, 800)

    os.remove(companion)
    assert client.get(f"/thumbnails/{pid}.jpg?source=jpeg").status_code == 404
    assert client.get(f"/photos/{pid}/preview?size=1920&source=jpeg").status_code == 404
    assert client.get(f"/photos/{pid}/original?source=jpeg").status_code == 404

    vireo_dir = os.path.dirname(thumb_dir)
    cached_raw = os.path.join(vireo_dir, "offline", "originals", f"{pid}.nef")
    cached_jpeg = os.path.join(vireo_dir, "offline", "companions", f"{pid}.jpg")
    os.makedirs(os.path.dirname(cached_raw), exist_ok=True)
    os.makedirs(os.path.dirname(cached_jpeg), exist_ok=True)
    Image.new("RGB", (800, 600), (210, 25, 210)).save(
        cached_raw, "JPEG",
    )
    Image.new("RGB", (800, 600), (20, 210, 210)).save(
        cached_jpeg, "JPEG",
    )
    os.remove(os.path.join(folder, "bird.nef"))
    db.caches.offline_original_upsert(
        pid,
        os.path.relpath(cached_raw, vireo_dir),
        None,
        os.path.relpath(cached_jpeg, vireo_dir),
        os.path.getsize(cached_raw) + os.path.getsize(cached_jpeg),
        100,
        1.0,
        "2026-07-14T00:00:00Z",
        "cached",
    )
    db.commit()

    for endpoint in (
        f"/thumbnails/{pid}.jpg",
        f"/photos/{pid}/preview?size=1920",
        f"/photos/{pid}/original",
    ):
        joiner = "&" if "?" in endpoint else "?"
        jpeg_rgb, _ = fetch_render(endpoint + joiner + "source=jpeg")
        raw_rgb, _ = fetch_render(endpoint + joiner + "source=raw")
        assert jpeg_rgb[1] > 180 and jpeg_rgb[2] > 180
        assert raw_rgb[0] > 180 and raw_rgb[2] > 180


def test_pair_source_ignored_for_jpeg_primary_with_raw_companion(
    tmp_path, monkeypatch,
):
    """A JPEG primary with a RAW companion is not a RAW+JPEG pair — the server
    must silently ignore ?source= overrides and always serve the canonical
    JPEG pixels, matching the client behavior of not exposing a toggle."""
    app, db, pid, _ = _make_app_with_real_photo(
        tmp_path, monkeypatch, filename="developed.jpg",
    )
    folder = db.conn.execute(
        "SELECT path FROM folders WHERE id=(SELECT folder_id FROM photos WHERE id=?)",
        (pid,),
    ).fetchone()["path"]
    companion = os.path.join(folder, "developed.nef")
    Image.new("RGB", (400, 300), (10, 10, 10)).save(companion, "JPEG")
    db.conn.execute(
        "UPDATE photos SET companion_path='developed.nef' WHERE id=?", (pid,),
    )
    db.conn.commit()

    client = app.test_client()
    # For a JPEG primary, both source overrides must fall through to the
    # canonical render path (which serves the primary JPEG) rather than 404
    # or reach into the RAW companion.
    for suffix in ("?source=jpeg", "?source=raw", ""):
        resp = client.get(f"/thumbnails/{pid}.jpg{suffix}")
        assert resp.status_code == 200, (suffix, resp.status_code)
    for suffix in ("?source=jpeg", "?source=raw"):
        resp = client.get(f"/photos/{pid}/preview?size=1920&source={suffix.split('=')[1]}")
        assert resp.status_code == 200, (suffix, resp.status_code)
        resp = client.get(f"/photos/{pid}/original{suffix}")
        assert resp.status_code == 200, (suffix, resp.status_code)


def test_pair_source_gated_for_raw_primary_with_non_jpeg_companion(
    tmp_path, monkeypatch,
):
    """A RAW primary paired with a non-JPEG sidecar (e.g. an XMP) is not a
    RAW+JPEG pair. ``?source=raw`` should still serve RAW pixels since the
    primary itself is RAW, but ``?source=jpeg`` has no valid target and must
    fail cleanly — the client must not present a toggle UI for these."""
    app, db, pid, _ = _make_app_with_real_photo(
        tmp_path, monkeypatch, filename="bird.nef",
    )
    folder = db.conn.execute(
        "SELECT path FROM folders WHERE id=(SELECT folder_id FROM photos WHERE id=?)",
        (pid,),
    ).fetchone()["path"]
    sidecar = os.path.join(folder, "bird.xmp")
    with open(sidecar, "w") as fh:
        fh.write("<x:xmpmeta/>")
    db.conn.execute(
        "UPDATE photos SET companion_path='bird.xmp' WHERE id=?", (pid,),
    )
    db.conn.commit()

    import image_loader

    real_load = image_loader.load_image

    def load_selected(path, max_size=None, **kwargs):
        if str(path).lower().endswith(".nef"):
            return Image.new("RGB", (800, 600), (200, 30, 30))
        return real_load(path, max_size=max_size, **kwargs)

    monkeypatch.setattr(image_loader, "load_image", load_selected)
    import thumbnails
    monkeypatch.setattr(thumbnails, "load_image", load_selected)

    client = app.test_client()
    # source=raw is honored (primary is RAW).
    assert client.get(f"/thumbnails/{pid}.jpg?source=raw").status_code == 200
    assert (
        client.get(f"/photos/{pid}/preview?size=1920&source=raw").status_code == 200
    )
    assert client.get(f"/photos/{pid}/original?source=raw").status_code == 200
    # source=jpeg has no target (companion is not JPEG) — fail cleanly, not 500.
    assert client.get(f"/thumbnails/{pid}.jpg?source=jpeg").status_code == 404
    assert (
        client.get(f"/photos/{pid}/preview?size=1920&source=jpeg").status_code == 404
    )
    assert client.get(f"/photos/{pid}/original?source=jpeg").status_code == 404


def test_serve_thumbnail_regenerates_on_cache_miss(tmp_path, monkeypatch):
    """When the thumbnail JPEG is missing on disk but the photo exists,
    the route must regenerate it and serve it — never 404 — and the
    file must persist for next time. This is the encounter-grid card
    self-heal path: a wiped or never-populated cache should not leave
    blank tiles."""
    app, db, pid, thumb_dir = _make_app_with_real_photo(tmp_path, monkeypatch)
    thumb_file = os.path.join(thumb_dir, f"{pid}.jpg")
    assert not os.path.exists(thumb_file), "precondition: cache miss"

    client = app.test_client()
    resp = client.get(f"/thumbnails/{pid}.jpg")

    assert resp.status_code == 200, (
        f"thumbnail route should self-heal on miss, got {resp.status_code}"
    )
    assert resp.mimetype in ("image/jpeg", "image/jpg")
    # Body must be a real JPEG (SOI marker = FF D8).
    assert resp.data[:2] == b"\xff\xd8", "response body is not a JPEG"

    # Persisted: the file is now on disk for future requests.
    assert os.path.exists(thumb_file), "regenerated thumbnail must be saved to disk"

    # And photos.thumb_path is set so the dashboard's coverage query
    # reflects the heal.
    row = db.conn.execute(
        "SELECT thumb_path FROM photos WHERE id=?", (pid,)
    ).fetchone()
    assert row["thumb_path"] == f"{pid}.jpg"


def test_grid_render_limit_spares_viewer_and_cache_hits(tmp_path, monkeypatch):
    import threading

    from web import media_thumbnails

    app, db, pid, thumb_dir = _make_app_with_real_photo(tmp_path, monkeypatch)
    client = app.test_client()
    url = f"/api/library/media/{db.library.catalog()}/{pid}/thumbnail"
    queued = {"X-Vireo-Thumbnail-Queue": "1"}
    slots = threading.BoundedSemaphore(1)
    monkeypatch.setattr(media_thumbnails, "_grid_renders", slots)
    with slots:
        assert client.get(url, headers=queued).status_code == 429
        assert not os.path.exists(os.path.join(thumb_dir, f"{pid}.jpg"))
        # Opening the photo directly can still render it. Once cached,
        # even the queued request can serve it with no free render slots.
        direct = client.get(url)
        assert direct.status_code == 200
        assert client.get(url, headers=queued).data == direct.data


def test_serve_thumbnail_serves_cached_without_regenerating(tmp_path, monkeypatch):
    """When the file is already on disk, the route must not re-decode the
    source — that would burn CPU on every encounter-grid scroll."""
    app, _db, pid, thumb_dir = _make_app_with_real_photo(tmp_path, monkeypatch)

    # Pre-populate with a sentinel image whose bytes we recognise.
    thumb_file = os.path.join(thumb_dir, f"{pid}.jpg")
    Image.new("RGB", (50, 50), (1, 2, 3)).save(thumb_file, "JPEG", quality=70)
    sentinel_size = os.path.getsize(thumb_file)

    client = app.test_client()
    resp = client.get(f"/thumbnails/{pid}.jpg")

    assert resp.status_code == 200
    # The cached file must have been served unmodified.
    assert os.path.getsize(thumb_file) == sentinel_size


def test_serve_thumbnail_404s_for_deleted_photo(tmp_path, monkeypatch):
    """When the photo is gone from the DB (stale URL from a cached
    pipeline_results JSON), the route correctly 404s. There is nothing
    to regenerate."""
    app, db, pid, _thumb_dir = _make_app_with_real_photo(tmp_path, monkeypatch)
    db.conn.execute("DELETE FROM photos WHERE id=?", (pid,))
    db.conn.commit()

    client = app.test_client()
    resp = client.get(f"/thumbnails/{pid}.jpg")

    assert resp.status_code == 404


def test_serve_thumbnail_regenerates_when_cached_predates_source(
    tmp_path, monkeypatch,
):
    """Reused photo IDs leave behind cached thumbnails belonging to the
    previous tenant of that ID. ``photos.id`` is INTEGER PRIMARY KEY
    *without* AUTOINCREMENT, so SQLite reuses the highest freed rowids
    on the next insert. Combined with delete paths that don't clean up
    the on-disk cache (``audit.remove_orphans``, folder consolidation,
    companion-pair dedup in the scanner), a thumbnail at ``<id>.jpg``
    can persist after its original photo is gone, and a *different*
    photo later inserted at the same ID gets the stale image served on
    every grid scroll. The route must compare the cached thumbnail's
    mtime against the photo's ``file_mtime`` and regenerate when the
    cache predates the source — anchoring correctness in the data
    rather than depending on every delete site to clean up.
    """
    app, db, pid, thumb_dir = _make_app_with_real_photo(tmp_path, monkeypatch)

    # Pre-populate a sentinel thumbnail (the "stale" tenant). Backdate it
    # so its mtime is older than the photo's file_mtime — this is the
    # condition the route must detect.
    thumb_file = os.path.join(thumb_dir, f"{pid}.jpg")
    Image.new("RGB", (50, 50), (1, 2, 3)).save(thumb_file, "JPEG", quality=70)
    sentinel_size = os.path.getsize(thumb_file)
    photo_mtime = db.conn.execute(
        "SELECT file_mtime FROM photos WHERE id=?", (pid,)
    ).fetchone()["file_mtime"]
    stale_mtime = photo_mtime - 86400  # one day older than the source
    os.utime(thumb_file, (stale_mtime, stale_mtime))

    client = app.test_client()
    resp = client.get(f"/thumbnails/{pid}.jpg")

    assert resp.status_code == 200
    assert resp.data[:2] == b"\xff\xd8", "response body is not a JPEG"
    # The stale sentinel was 50x50 at quality 70; a regenerated thumbnail
    # of the 800x600 source at quality 85 produces a different file size.
    # Comparing sizes is enough to prove the file was rewritten — we
    # don't need to round-trip through PIL.
    assert os.path.getsize(thumb_file) != sentinel_size, (
        "stale thumbnail was served unchanged; the route did not "
        "detect that the cached file predates the source"
    )
    # And the regenerated thumb's mtime is now >= file_mtime, so a
    # subsequent request hits the fast path.
    assert os.path.getmtime(thumb_file) >= photo_mtime


def test_serve_thumbnail_handles_race_between_exists_and_getmtime(
    tmp_path, monkeypatch,
):
    """The cache-hit path checks ``os.path.exists`` then calls
    ``os.path.getmtime`` separately. If the cached file vanishes between
    those two syscalls — concurrent ``Clear cache`` from Settings, a
    parallel regeneration that unlinked the stale file, an external
    cleanup process — ``getmtime`` raises ``FileNotFoundError``. The
    route must catch that and treat the request as a cache miss, not
    propagate to Flask's global handler as a 500.

    Simulated by monkeypatching ``os.path.getmtime`` to raise unconditionally
    once. The route must respond 200 (regenerated) — and never 500 —
    proving the race is handled.
    """
    import app as app_module

    app, _db, pid, thumb_dir = _make_app_with_real_photo(tmp_path, monkeypatch)

    # Stage a cached file so the ``os.path.exists`` branch is taken,
    # but make ``getmtime`` raise as if the file disappeared between
    # the two syscalls. Patching the symbol the route uses
    # (``app_module.os.path.getmtime``) reaches inside the request
    # thread without affecting test infrastructure.
    thumb_file = os.path.join(thumb_dir, f"{pid}.jpg")
    Image.new("RGB", (50, 50), (1, 2, 3)).save(thumb_file, "JPEG", quality=70)

    real_getmtime = app_module.os.path.getmtime
    raised = {"count": 0}

    def racing_getmtime(path):
        if path == thumb_file and raised["count"] == 0:
            raised["count"] += 1
            raise FileNotFoundError(2, "File not found", path)
        return real_getmtime(path)

    monkeypatch.setattr(app_module.os.path, "getmtime", racing_getmtime)

    client = app.test_client()
    resp = client.get(f"/thumbnails/{pid}.jpg")

    assert resp.status_code == 200, (
        f"race between exists() and getmtime() leaked a {resp.status_code} "
        f"to the user; the route should treat the missing file as a cache "
        f"miss and self-heal"
    )
    assert resp.data[:2] == b"\xff\xd8", "response body is not a JPEG"
    assert raised["count"] == 1, "test setup did not exercise the race"


def test_serve_thumbnail_does_not_loop_on_future_dated_source(
    tmp_path, monkeypatch,
):
    """``photos.file_mtime`` can legitimately be in the future — files
    copied from a machine with clock skew, archives that preserve
    future filesystem timestamps, NEFs whose embedded metadata reflects
    a different timezone. A naive ``cached_mtime < file_mtime`` check
    treats every request as stale because the regenerated thumbnail's
    own mtime defaults to ``time.time()``, which is still less than the
    stored future ``file_mtime``. The route must break the loop after
    regeneration so a subsequent request hits the fast path instead of
    re-decoding the source on every grid scroll.
    """
    import time as _time

    app, db, pid, thumb_dir = _make_app_with_real_photo(tmp_path, monkeypatch)
    # Set the photo's file_mtime to one day in the future, simulating
    # the clock-skew / preserved-future-timestamp case.
    future_mtime = _time.time() + 86400
    db.conn.execute(
        "UPDATE photos SET file_mtime=? WHERE id=?", (future_mtime, pid),
    )
    db.conn.commit()

    thumb_file = os.path.join(thumb_dir, f"{pid}.jpg")
    assert not os.path.exists(thumb_file), "precondition: cache miss"

    client = app.test_client()
    # First request triggers regeneration (cache miss → self-heal path).
    resp1 = client.get(f"/thumbnails/{pid}.jpg")
    assert resp1.status_code == 200
    assert os.path.exists(thumb_file)
    after_first = os.path.getmtime(thumb_file)

    # Second request must NOT regenerate. If the freshness check still
    # fires for future-dated sources, the route would unlink the file
    # and re-encode the source, bumping the mtime to a new ``now``.
    resp2 = client.get(f"/thumbnails/{pid}.jpg")
    assert resp2.status_code == 200
    after_second = os.path.getmtime(thumb_file)
    assert after_second == after_first, (
        "thumbnail regenerated a second time despite being just-written; "
        "future-dated photos.file_mtime causes an infinite regeneration "
        "loop on every request"
    )


def test_serve_thumbnail_serves_cached_when_thumb_newer_than_source(
    tmp_path, monkeypatch,
):
    """The stale-cache guard must not regress the common case: a thumbnail
    generated *after* its source file was last modified is fresh and
    must be served without re-decoding. Otherwise every grid scroll
    burns CPU on a thumbnail re-render."""
    app, db, pid, thumb_dir = _make_app_with_real_photo(tmp_path, monkeypatch)

    thumb_file = os.path.join(thumb_dir, f"{pid}.jpg")
    Image.new("RGB", (50, 50), (1, 2, 3)).save(thumb_file, "JPEG", quality=70)
    sentinel_size = os.path.getsize(thumb_file)
    photo_mtime = db.conn.execute(
        "SELECT file_mtime FROM photos WHERE id=?", (pid,)
    ).fetchone()["file_mtime"]
    fresh_mtime = photo_mtime + 60  # generated after the source was written
    os.utime(thumb_file, (fresh_mtime, fresh_mtime))

    client = app.test_client()
    resp = client.get(f"/thumbnails/{pid}.jpg")

    assert resp.status_code == 200
    assert os.path.getsize(thumb_file) == sentinel_size, (
        "fresh cached thumbnail was rewritten — the stale-cache guard "
        "is firing on cache hits where it shouldn't"
    )


def test_serve_thumbnail_404s_for_non_numeric_filename(tmp_path, monkeypatch):
    """Garbage URLs (e.g. /thumbnails/foo.jpg) must 404 cleanly without
    raising — defends the route against arbitrary path probes."""
    app, *_ = _make_app_with_real_photo(tmp_path, monkeypatch)
    client = app.test_client()
    resp = client.get("/thumbnails/not-a-number.jpg")
    assert resp.status_code == 404


def test_serve_thumbnail_prefers_working_copy_over_source(tmp_path, monkeypatch):
    """When a working copy exists, the self-heal must use it instead of
    the original. This matters for RAW formats whose original cannot be
    decoded by libraw — the working copy was extracted from the embedded
    JPEG at scan time and is the only readable source."""
    app, db, pid, thumb_dir = _make_app_with_real_photo(
        tmp_path, monkeypatch, filename="bird.jpg",
    )

    # Replace the original on disk with garbage so any attempt to decode
    # it fails. The working copy is the only readable source.
    photos_row = db.conn.execute(
        "SELECT f.path, p.filename FROM photos p JOIN folders f ON f.id=p.folder_id WHERE p.id=?",
        (pid,),
    ).fetchone()
    original_path = os.path.join(photos_row["path"], photos_row["filename"])
    with open(original_path, "wb") as f:
        f.write(b"not a real image")

    # Stage a working copy at the canonical location.
    vireo_dir = os.path.dirname(thumb_dir)
    wc_dir = os.path.join(vireo_dir, "working")
    os.makedirs(wc_dir, exist_ok=True)
    wc_path = os.path.join(wc_dir, f"{pid}.jpg")
    Image.new("RGB", (1024, 768), (50, 200, 50)).save(wc_path, "JPEG")
    db.conn.execute(
        "UPDATE photos SET working_copy_path=? WHERE id=?",
        (f"working/{pid}.jpg", pid),
    )
    db.conn.commit()

    client = app.test_client()
    resp = client.get(f"/thumbnails/{pid}.jpg")

    assert resp.status_code == 200, (
        "self-heal should fall through to the working copy when the "
        "original is unreadable"
    )
    assert resp.data[:2] == b"\xff\xd8"
    assert os.path.exists(os.path.join(thumb_dir, f"{pid}.jpg"))


def test_serve_thumbnail_retries_original_after_working_copy_eviction(
    tmp_path, monkeypatch,
):
    """Eviction between thumbnail source selection and decode must recover."""
    import thumbnails

    app, db, pid, thumb_dir = _make_app_with_real_photo(
        tmp_path, monkeypatch, filename="bird.jpg",
    )
    photo = db.photos.get(pid)
    folder = db.folders.get(photo["folder_id"])
    original_path = os.path.join(folder["path"], photo["filename"])
    vireo_dir = os.path.dirname(thumb_dir)
    working_dir = os.path.join(vireo_dir, "working")
    os.makedirs(working_dir, exist_ok=True)
    wc_path = os.path.join(working_dir, f"{pid}.jpg")
    Image.new("RGB", (800, 600), (20, 180, 20)).save(wc_path, "JPEG")
    db.conn.execute(
        "UPDATE photos SET working_copy_path=? WHERE id=?",
        (f"working/{pid}.jpg", pid),
    )
    db.conn.commit()
    db.set_photo_edit_recipe(
        pid, {"crop": {"x": 0, "y": 0, "w": 0.75, "h": 1}},
    )
    db.commit()

    real_load_image = thumbnails.load_image
    loaded_paths = []

    def evicting_load(path, *args, **kwargs):
        loaded_paths.append(os.path.abspath(path))
        if os.path.abspath(path) == os.path.abspath(wc_path):
            with contextlib.suppress(FileNotFoundError):
                os.unlink(wc_path)
            return None
        return real_load_image(path, *args, **kwargs)

    monkeypatch.setattr(thumbnails, "load_image", evicting_load)

    response = app.test_client().get(f"/thumbnails/{pid}.jpg")

    assert response.status_code == 200
    assert os.path.abspath(wc_path) in loaded_paths
    assert os.path.abspath(original_path) in loaded_paths
    assert os.path.isfile(os.path.join(thumb_dir, f"{pid}.jpg"))


def test_serve_thumbnail_404s_when_source_is_unreadable(tmp_path, monkeypatch):
    """When neither the original nor a working copy is readable, the
    route must 404 (not 500). generate_thumbnail logs the cause."""
    app, db, pid, _thumb_dir = _make_app_with_real_photo(tmp_path, monkeypatch)

    # Make the only source unreadable.
    photos_row = db.conn.execute(
        "SELECT f.path, p.filename FROM photos p JOIN folders f ON f.id=p.folder_id WHERE p.id=?",
        (pid,),
    ).fetchone()
    original_path = os.path.join(photos_row["path"], photos_row["filename"])
    with open(original_path, "wb") as f:
        f.write(b"not a real image")

    client = app.test_client()
    resp = client.get(f"/thumbnails/{pid}.jpg")
    assert resp.status_code == 404


def test_serve_thumbnail_skips_recent_failed_raw_working_copy(
    tmp_path, monkeypatch,
):
    """A RAW row that already failed working-copy extraction at the current
    mtime must not retry RAW decode in the thumbnail request thread.
    """
    import thumbnails

    app, db, pid, _thumb_dir = _make_app_with_real_photo(tmp_path, monkeypatch)
    folder = db.conn.execute(
        "SELECT f.path FROM photos p JOIN folders f ON f.id=p.folder_id WHERE p.id=?",
        (pid,),
    ).fetchone()
    with open(os.path.join(folder["path"], "bad.NEF"), "wb") as f:
        f.write(b"not a decodable raw")
    file_mtime = db.conn.execute(
        "SELECT file_mtime FROM photos WHERE id=?", (pid,)
    ).fetchone()["file_mtime"]
    db.conn.execute(
        """UPDATE photos
           SET filename='bad.NEF', extension='.nef',
               working_copy_path=NULL,
               working_copy_failed_at=datetime('now'),
               working_copy_failed_mtime=?
           WHERE id=?""",
        (file_mtime, pid),
    )
    db.conn.commit()

    called = {"generate": False}

    def fail_if_called(*_args, **_kwargs):
        called["generate"] = True
        raise AssertionError("thumbnail request retried failed RAW decode")

    monkeypatch.setattr(thumbnails, "generate_thumbnail", fail_if_called)

    client = app.test_client()
    resp = client.get(f"/thumbnails/{pid}.jpg")

    assert resp.status_code == 404
    assert called["generate"] is False


def test_serve_thumbnail_skips_failed_raw_after_crop_rejects_working_copy(
    tmp_path, monkeypatch,
):
    """A crop-insufficient WC must not mask a current RAW failure marker."""
    import thumbnails

    app, db, pid, thumb_dir = _make_app_with_real_photo(
        tmp_path, monkeypatch, filename="bad.NEF",
    )
    vireo_dir = os.path.dirname(thumb_dir)
    wc_dir = os.path.join(vireo_dir, "working")
    os.makedirs(wc_dir, exist_ok=True)
    wc_path = os.path.join(wc_dir, f"{pid}.jpg")
    Image.new("RGB", (200, 150), (50, 200, 50)).save(wc_path, "JPEG")
    file_mtime = db.conn.execute(
        "SELECT file_mtime FROM photos WHERE id=?", (pid,)
    ).fetchone()["file_mtime"]
    db.conn.execute(
        """UPDATE photos
           SET extension='.nef',
               width=800,
               height=600,
               working_copy_path=?,
               working_copy_failed_at=datetime('now'),
               working_copy_failed_mtime=?,
               working_copy_failed_source='source'
           WHERE id=?""",
        (f"working/{pid}.jpg", file_mtime, pid),
    )
    db.conn.commit()
    db.set_photo_edit_recipe(
        pid,
        {"crop": {"x": 0, "y": 0, "w": 0.5, "h": 1}},
    )
    db.commit()

    called = {"generate": False}

    def fail_if_called(*_args, **_kwargs):
        called["generate"] = True
        raise AssertionError("thumbnail request retried failed RAW decode")

    monkeypatch.setattr(thumbnails, "generate_thumbnail", fail_if_called)

    client = app.test_client()
    resp = client.get(f"/thumbnails/{pid}.jpg")

    assert resp.status_code == 404
    assert called["generate"] is False


def test_serve_thumbnail_refreshes_failure_marker_when_stale_retry_fails(
    tmp_path, monkeypatch,
):
    """A stale RAW failure may retry once; if thumbnail regeneration still
    fails, the route should refresh the marker so later requests fail fast."""
    import thumbnails

    app, db, pid, _thumb_dir = _make_app_with_real_photo(tmp_path, monkeypatch)
    folder = db.conn.execute(
        "SELECT f.path FROM photos p JOIN folders f ON f.id=p.folder_id WHERE p.id=?",
        (pid,),
    ).fetchone()
    with open(os.path.join(folder["path"], "bad.NEF"), "wb") as f:
        f.write(b"not a decodable raw")
    file_mtime = db.conn.execute(
        "SELECT file_mtime FROM photos WHERE id=?", (pid,)
    ).fetchone()["file_mtime"]
    db.conn.execute(
        """UPDATE photos
           SET filename='bad.NEF', extension='.nef',
               working_copy_path=NULL,
               working_copy_failed_at=datetime('now', '-48 hours'),
               working_copy_failed_mtime=?
           WHERE id=?""",
        (file_mtime, pid),
    )
    db.conn.commit()

    monkeypatch.setattr(
        thumbnails, "generate_thumbnail", lambda *args, **kwargs: None,
    )

    client = app.test_client()
    resp = client.get(f"/thumbnails/{pid}.jpg")

    assert resp.status_code == 404
    row = db.conn.execute(
        """SELECT working_copy_failed_mtime,
                  (julianday('now') - julianday(working_copy_failed_at))
                  * 24 * 60 * 60 AS age_seconds
           FROM photos WHERE id=?""",
        (pid,),
    ).fetchone()
    assert row["working_copy_failed_mtime"] == file_mtime
    assert row["age_seconds"] is not None and row["age_seconds"] < 60


def test_serve_thumbnail_does_not_refresh_raw_marker_on_cache_write_error(
    tmp_path, monkeypatch,
):
    """Thumbnail cache write failures should not be recorded as RAW failures."""
    import thumbnails

    app, db, pid, _thumb_dir = _make_app_with_real_photo(tmp_path, monkeypatch)
    folder = db.conn.execute(
        "SELECT f.path FROM photos p JOIN folders f ON f.id=p.folder_id WHERE p.id=?",
        (pid,),
    ).fetchone()
    with open(os.path.join(folder["path"], "bad.NEF"), "wb") as f:
        f.write(b"raw bytes")
    file_mtime = db.conn.execute(
        "SELECT file_mtime FROM photos WHERE id=?", (pid,)
    ).fetchone()["file_mtime"]
    db.conn.execute(
        """UPDATE photos
           SET filename='bad.NEF', extension='.nef',
               working_copy_path=NULL,
               working_copy_failed_at=datetime('now', '-48 hours'),
               working_copy_failed_mtime=?
           WHERE id=?""",
        (file_mtime, pid),
    )
    db.conn.commit()

    def fail_write(*_args, **_kwargs):
        raise OSError("thumbnail cache is unwritable")

    monkeypatch.setattr(thumbnails, "generate_thumbnail", fail_write)

    client = app.test_client()
    resp = client.get(f"/thumbnails/{pid}.jpg")

    assert resp.status_code == 404
    row = db.conn.execute(
        """SELECT (julianday('now') - julianday(working_copy_failed_at))
                  * 24 * 60 * 60 AS age_seconds
           FROM photos WHERE id=?""",
        (pid,),
    ).fetchone()
    assert row["age_seconds"] is not None and row["age_seconds"] > 24 * 60 * 60


def test_serve_thumbnail_resolves_when_folder_status_is_missing(tmp_path, monkeypatch):
    """The self-heal must use the photo's actual folder path even when
    the folder's status is ``'missing'``. ``folders.tree()`` filters
    out ``'missing'`` folders, which would leave the canonical-path
    helper with an empty mapping and silently fall back to
    ``os.path.join('', photo['filename'])`` — a CWD-relative path.

    A request can land on this code path while a network mount briefly
    flaps (the health loop flips status to ``'missing'``) or before the
    next health pass clears a transient state. Resolving CWD-relative
    is wrong in either case: at best the request 404s nondeterministically,
    at worst it persists a thumbnail derived from an unrelated file with
    the same basename in the server's working directory.
    """
    app, db, pid, thumb_dir = _make_app_with_real_photo(tmp_path, monkeypatch)

    # Mark the photo's folder as missing — but the source file is still
    # on disk (the canonical case is a flapping mount, not a real
    # delete). The route must still resolve via the actual folder path.
    db.conn.execute("UPDATE folders SET status = 'missing'")
    db.conn.commit()

    # Sanity: folders.tree (the prior lookup) would now omit this
    # folder, forcing the buggy CWD fallback.
    assert db.folders.tree() == [], (
        "precondition: folder is filtered out of the workspace tree once "
        "marked missing — the bug we're guarding against"
    )

    # Pollute CWD with a same-named file that contains different bytes
    # so a CWD-relative resolution would silently feed unrelated pixels
    # into the thumbnail (and persist it to disk under photo_id.jpg).
    cwd_decoy_dir = tmp_path / "cwd"
    cwd_decoy_dir.mkdir()
    decoy = cwd_decoy_dir / "bird.jpg"
    Image.new("RGB", (800, 600), (10, 250, 10)).save(str(decoy), "JPEG")
    monkeypatch.chdir(str(cwd_decoy_dir))

    client = app.test_client()
    resp = client.get(f"/thumbnails/{pid}.jpg")

    assert resp.status_code == 200, (
        "self-heal must resolve via the photo's folder regardless of "
        f"folder status, got {resp.status_code}"
    )
    assert resp.data[:2] == b"\xff\xd8"
    assert os.path.exists(os.path.join(thumb_dir, f"{pid}.jpg"))


def test_serve_thumbnail_retains_cache_for_unlinked_photo(
    tmp_path, monkeypatch,
):
    """The stale-cache guard fires before any workspace check, so a
    request for a photo outside the active workspace can still drive
    the unlink-and-regen branch — destroying another workspace's
    cached thumbnail as a side effect, even though the request
    ultimately 404s. The fix is to validate workspace access before
    mutating the cache: stale-detection is fine, but the on-disk
    unlink must not happen until we know the active workspace owns
    the photo. Otherwise a single ill-aimed grid scroll on
    workspace B could wipe workspace A's thumbnails.
    """
    app, db, pid, thumb_dir = _make_app_with_real_photo(tmp_path, monkeypatch)

    # Stage a stale cached file for the photo so the staleness guard
    # would normally fire (cached_mtime older than file_mtime).
    thumb_file = os.path.join(thumb_dir, f"{pid}.jpg")
    Image.new("RGB", (50, 50), (1, 2, 3)).save(thumb_file, "JPEG", quality=70)
    photo_mtime = db.conn.execute(
        "SELECT file_mtime FROM photos WHERE id=?", (pid,)
    ).fetchone()["file_mtime"]
    stale_mtime = photo_mtime - 86400
    os.utime(thumb_file, (stale_mtime, stale_mtime))

    # Retain the catalog row and cached thumbnail after unlinking.
    unlink_library_folders(db)
    db.commit()

    client = app.test_client()
    resp = client.get(f"/thumbnails/{pid}.jpg")
    assert resp.status_code == 404
    # The hidden photo's cached thumbnail must survive the request.
    assert os.path.exists(thumb_file), (
        "cross-workspace request unlinked another workspace's cached "
        "thumbnail; the staleness guard must not mutate cache files "
        "for photos the library cannot see"
    )


def test_duplicate_thumbnail_serves_group_member_outside_library(
    tmp_path, monkeypatch,
):
    """The duplicate scan is library-wide, so the Duplicates page shows
    copies the active workspace does not. ``/thumbnails/<id>.jpg`` 404s on
    those; ``/thumbnails/duplicate/<id>.jpg`` must serve (and self-heal)
    any member of a duplicate group."""
    app, db, pid, thumb_dir = _make_app_with_real_photo(tmp_path, monkeypatch)
    row = db.conn.execute(
        "SELECT folder_id, file_size, file_mtime FROM photos WHERE id=?", (pid,),
    ).fetchone()
    twin = photo_ingest.add_photo(
        db, folder_id=row["folder_id"], filename="bird-2.jpg", extension=".jpg",
        file_size=row["file_size"], file_mtime=row["file_mtime"],
    )
    db.conn.execute(
        "UPDATE photos SET file_hash='HDUP' WHERE id IN (?, ?)", (pid, twin),
    )
    db.conn.commit()
    unlink_library_folders(db)

    client = app.test_client()
    assert client.get(f"/thumbnails/{pid}.jpg").status_code == 404

    resp = client.get(f"/thumbnails/duplicate/{pid}.jpg")
    assert resp.status_code == 200
    assert resp.data[:2] == b"\xff\xd8"
    assert os.path.exists(os.path.join(thumb_dir, f"{pid}.jpg"))
    assert db.conn.execute(
        "SELECT thumb_path FROM photos WHERE id=?", (pid,),
    ).fetchone()["thumb_path"] == f"{pid}.jpg"


def test_duplicate_thumbnail_refuses_photo_outside_any_duplicate_group(
    tmp_path, monkeypatch,
):
    """Without a hash twin the photo is not on the Duplicates page, so the
    route keeps the workspace boundary and 404s without generating."""
    app, db, pid, thumb_dir = _make_app_with_real_photo(tmp_path, monkeypatch)
    db.conn.execute("UPDATE photos SET file_hash='HSOLO' WHERE id=?", (pid,))
    db.conn.commit()
    unlink_library_folders(db)

    client = app.test_client()
    assert client.get(f"/thumbnails/duplicate/{pid}.jpg").status_code == 404
    assert client.get("/thumbnails/duplicate/nope.jpg").status_code == 404
    assert not os.path.exists(os.path.join(thumb_dir, f"{pid}.jpg"))


def test_serve_thumbnail_does_not_pin_stale_when_unlink_fails(
    tmp_path, monkeypatch,
):
    """If ``os.remove`` fails on the stale file (Windows file lock,
    permissions, antivirus quarantine), ``generate_thumbnail`` short-
    circuits because its destination still exists, so the stale JPEG
    is never re-encoded. Aligning the file's mtime to the source's
    ``file_mtime`` afterward would mark the stale image as fresh
    forever — pinning the wrong image until manual cache clear.

    The route must detect this and either skip the mtime alignment
    (so the next request retries) or refuse to call ``generate_thumbnail``
    when the stale file is still on disk. Either way: a request that
    cannot rewrite the file must NOT advance its mtime.
    """
    import app as app_module

    app, db, pid, thumb_dir = _make_app_with_real_photo(tmp_path, monkeypatch)

    # Stage a stale cached file. Give it sentinel bytes so we can
    # confirm the stale content is still on disk afterward.
    thumb_file = os.path.join(thumb_dir, f"{pid}.jpg")
    Image.new("RGB", (50, 50), (1, 2, 3)).save(thumb_file, "JPEG", quality=70)
    sentinel_bytes = open(thumb_file, "rb").read()
    photo_mtime = db.conn.execute(
        "SELECT file_mtime FROM photos WHERE id=?", (pid,)
    ).fetchone()["file_mtime"]
    stale_mtime = photo_mtime - 86400
    os.utime(thumb_file, (stale_mtime, stale_mtime))

    # Make ``os.remove`` fail when called on this thumbnail — simulating
    # a file lock or permission denial. Other unlink calls in the test
    # process must keep working.
    real_remove = app_module.os.remove

    def failing_remove(path, *args, **kwargs):
        if path == thumb_file:
            raise PermissionError(13, "Permission denied", path)
        return real_remove(path, *args, **kwargs)

    monkeypatch.setattr(app_module.os, "remove", failing_remove)

    client = app.test_client()
    resp = client.get(f"/thumbnails/{pid}.jpg")
    assert resp.status_code == 200

    # The on-disk file must still be the stale sentinel — generate_thumbnail
    # short-circuited because os.remove couldn't drop the file.
    assert open(thumb_file, "rb").read() == sentinel_bytes
    # And critically, its mtime must NOT have been advanced to the
    # source's file_mtime — that would falsely mark it fresh and pin
    # the wrong image indefinitely. Allow equality with the original
    # stale_mtime; the route is permitted to leave it untouched.
    assert os.path.getmtime(thumb_file) < photo_mtime, (
        "stale thumbnail was pinned as fresh after a failed unlink; "
        "next request will not retry the regen and the wrong image "
        "stays cached forever"
    )


def test_serve_thumbnail_404s_for_photo_outside_library(tmp_path, monkeypatch):
    """An unlinked photo must never resolve to a same-named file in the working directory."""
    app, db, pid, _thumb_dir = _make_app_with_real_photo(tmp_path, monkeypatch)

    unlink_library_folders(db)
    db.commit()

    client = app.test_client()
    resp = client.get(f"/thumbnails/{pid}.jpg")
    assert resp.status_code == 404, (
        "thumbnail self-heal must not serve an unlinked photo"
    )


def test_serve_thumbnail_does_not_serve_stale_pixels_when_unlink_fails(
    tmp_path, monkeypatch,
):
    """A stale thumbnail we cannot delete must not be served either.

    This branch fires for recycled rowids, so the cached pixels belong to
    a *different photo*. The old behaviour served the file "once" and
    retried the unlink next request — but if the lock persists (which is
    what locks do), every request serves the previous owner's image. A
    broken image is better than the wrong bird.

    The route now regenerates to a ``{photo_id}_regen.jpg`` sidecar and
    serves that. The sidecar's ``{photo_id}_*`` shape means the existing
    recycled-id purge and delete cleanup already sweep it.
    """
    import app as app_module

    app, db, pid, thumb_dir = _make_app_with_real_photo(tmp_path, monkeypatch)

    thumb_file = os.path.join(thumb_dir, f"{pid}.jpg")
    # 50x50 flat colour at q70 — nothing like the 800x600 real source, so
    # a byte comparison is decisive.
    Image.new("RGB", (50, 50), (1, 2, 3)).save(thumb_file, "JPEG", quality=70)
    sentinel_bytes = open(thumb_file, "rb").read()
    photo_mtime = db.conn.execute(
        "SELECT file_mtime FROM photos WHERE id=?", (pid,)
    ).fetchone()["file_mtime"]
    stale_mtime = photo_mtime - 86400
    os.utime(thumb_file, (stale_mtime, stale_mtime))

    real_remove = app_module.os.remove

    def failing_remove(path, *args, **kwargs):
        if path == thumb_file:
            raise PermissionError(13, "Permission denied", path)
        return real_remove(path, *args, **kwargs)

    monkeypatch.setattr(app_module.os, "remove", failing_remove)

    client = app.test_client()
    resp = client.get(f"/thumbnails/{pid}.jpg")

    assert resp.status_code == 200
    assert resp.data != sentinel_bytes, (
        "the undeletable stale thumbnail was served; on a recycled rowid "
        "that is the previous owner's photo, and a persistent lock means "
        "every request shows it"
    )
    # The locked original is left alone, and the fresh bytes came from the
    # sidecar the purge globs already cover.
    assert open(thumb_file, "rb").read() == sentinel_bytes
    assert os.path.exists(os.path.join(thumb_dir, f"{pid}_regen.jpg"))


def test_thumbnail_raw_fallbacks_honor_an_explicit_cache_name():
    """The RAW-decode fallbacks must write to the caller's cache name.

    ``serve_thumbnail`` redirects to a ``<id>_regen.jpg`` sidecar when the
    real thumbnail is stale but undeletable. If the companion / working-copy
    fallbacks re-enter ``generate_thumbnail`` with the default ``<id>.jpg``
    they target that *locked stale file* — ``generate_thumbnail`` returns it
    as-is without generating, and the ``os.utime(result, ...)`` that follows
    pins the previous owner's pixels as permanently fresh, which is exactly
    what the freshness guard exists to prevent. The response meanwhile points
    at a sidecar nobody wrote.
    """
    import inspect

    import thumbnails as thumbnails_module

    for fn in (
        thumbnails_module._retry_thumbnail_with_companion,
        thumbnails_module._retry_thumbnail_with_working_copy,
    ):
        params = inspect.signature(fn).parameters
        assert "cache_name" in params, (
            f"{fn.__name__} cannot honor a caller-chosen cache name, so the "
            "sidecar redirect leaks back onto the locked default path"
        )
        src = inspect.getsource(fn)
        assert "cache_name=cache_name" in src, (
            f"{fn.__name__} accepts cache_name but does not forward it to "
            "generate_thumbnail"
        )


def test_serve_thumbnail_passes_sidecar_name_to_every_generation_call(
    tmp_path, monkeypatch,
):
    """No generation call may escape the sidecar redirect.

    Guards the wiring end-to-end: once ``serve_thumbnail`` has redirected to
    the sidecar, every ``generate_thumbnail`` it makes — primary or fallback
    — must carry that name.
    """
    import app as app_module

    app, db, pid, thumb_dir = _make_app_with_real_photo(tmp_path, monkeypatch)

    thumb_file = os.path.join(thumb_dir, f"{pid}.jpg")
    Image.new("RGB", (50, 50), (1, 2, 3)).save(thumb_file, "JPEG", quality=70)
    sentinel_bytes = open(thumb_file, "rb").read()
    photo_mtime = db.conn.execute(
        "SELECT file_mtime FROM photos WHERE id=?", (pid,)
    ).fetchone()["file_mtime"]
    os.utime(thumb_file, (photo_mtime - 86400, photo_mtime - 86400))

    real_remove = app_module.os.remove

    def failing_remove(path, *args, **kwargs):
        if path == thumb_file:
            raise PermissionError(13, "Permission denied", path)
        return real_remove(path, *args, **kwargs)

    monkeypatch.setattr(app_module.os, "remove", failing_remove)

    import thumbnails as thumbnails_module

    real_generate = thumbnails_module.generate_thumbnail
    seen_names = []

    def recording_generate(photo_id_, source, cache_dir, **kwargs):
        seen_names.append(kwargs.get("cache_name"))
        return real_generate(photo_id_, source, cache_dir, **kwargs)

    monkeypatch.setattr(
        thumbnails_module, "generate_thumbnail", recording_generate,
    )

    client = app.test_client()
    resp = client.get(f"/thumbnails/{pid}.jpg")

    assert resp.status_code == 200
    assert resp.data != sentinel_bytes
    assert seen_names, "no thumbnail generation happened"
    assert all(n == f"{pid}_regen.jpg" for n in seen_names), (
        f"a generation call escaped the sidecar redirect: {seen_names}"
    )
    assert open(thumb_file, "rb").read() == sentinel_bytes
    assert os.path.getmtime(thumb_file) < photo_mtime


def test_serve_thumbnail_404s_when_both_thumbnail_and_sidecar_are_locked(
    tmp_path, monkeypatch,
):
    """Nowhere safe to write means serve nothing, not the wrong photo.

    If a recycled id has an undeletable stale ``<id>.jpg`` *and* an
    undeletable stale ``<id>_regen.jpg``, suppressing the sidecar's removal
    failure and falling through would let ``generate_thumbnail`` short-
    circuit on the stale sidecar and return it — then ``os.utime(result,
    ...)`` marks the previous owner's pixels fresh and the response serves
    them. With both cache targets locked there is no safe file to write, so
    the honest answer is 404.
    """
    import app as app_module

    app, db, pid, thumb_dir = _make_app_with_real_photo(tmp_path, monkeypatch)

    photo_mtime = db.conn.execute(
        "SELECT file_mtime FROM photos WHERE id=?", (pid,)
    ).fetchone()["file_mtime"]
    stale = photo_mtime - 86400

    locked = {}
    for name in (f"{pid}.jpg", f"{pid}_regen.jpg"):
        path = os.path.join(thumb_dir, name)
        Image.new("RGB", (50, 50), (9, 9, 9)).save(path, "JPEG", quality=70)
        os.utime(path, (stale, stale))
        locked[path] = open(path, "rb").read()

    real_remove = app_module.os.remove

    def failing_remove(path, *args, **kwargs):
        if path in locked:
            raise PermissionError(13, "Permission denied", path)
        return real_remove(path, *args, **kwargs)

    monkeypatch.setattr(app_module.os, "remove", failing_remove)

    client = app.test_client()
    resp = client.get(f"/thumbnails/{pid}.jpg")

    assert resp.status_code == 404, (
        "with both the thumbnail and its sidecar stale and locked, the "
        "route served something — on a recycled rowid that is another "
        "photo's image"
    )
    # Neither locked file may be pinned as fresh; the next request retries.
    for path, original in locked.items():
        assert open(path, "rb").read() == original
        assert os.path.getmtime(path) < photo_mtime


def test_serve_thumbnail_sidecar_does_not_claim_coverage_for_the_stale_default(
    tmp_path, monkeypatch,
):
    """A sidecar serve must not record ``<id>.jpg`` as a done thumbnail.

    The real ``<id>.jpg`` is still the previous owner's locked, stale file.
    Writing ``photos.thumb_path = '<id>.jpg'`` would tell the coverage
    dashboard and ``backfill_thumb_paths`` this photo has a valid
    thumbnail, so nothing regenerates it once the lock clears — a status
    that claims work is finished when the next run would not be a no-op is
    exactly what CORE_PHILOSOPHY forbids.
    """
    import app as app_module

    app, db, pid, thumb_dir = _make_app_with_real_photo(tmp_path, monkeypatch)

    thumb_file = os.path.join(thumb_dir, f"{pid}.jpg")
    Image.new("RGB", (50, 50), (1, 2, 3)).save(thumb_file, "JPEG", quality=70)
    photo_mtime = db.conn.execute(
        "SELECT file_mtime FROM photos WHERE id=?", (pid,)
    ).fetchone()["file_mtime"]
    os.utime(thumb_file, (photo_mtime - 86400, photo_mtime - 86400))
    db.conn.execute("UPDATE photos SET thumb_path=NULL WHERE id=?", (pid,))
    db.conn.commit()

    real_remove = app_module.os.remove

    def failing_remove(path, *args, **kwargs):
        if path == thumb_file:
            raise PermissionError(13, "Permission denied", path)
        return real_remove(path, *args, **kwargs)

    monkeypatch.setattr(app_module.os, "remove", failing_remove)

    client = app.test_client()
    resp = client.get(f"/thumbnails/{pid}.jpg")
    assert resp.status_code == 200

    stored = db.conn.execute(
        "SELECT thumb_path FROM photos WHERE id=?", (pid,)
    ).fetchone()["thumb_path"]
    assert stored is None, (
        f"thumb_path was set to {stored!r} while the real thumbnail is "
        "still the locked stale file; coverage would report this photo "
        "done and never regenerate it"
    )


class _FakeVolumeGate:
    """Stands in for ``volume_reachability.get_shared()`` in the thumbnail route."""

    def __init__(self, reachable, root="/Volumes/NAS"):
        self.reachable = reachable
        self.root = root
        self.checked = []
        self.marked = []

    def check(self, path):
        self.checked.append(path)
        return self.root, self.reachable

    def current_generation(self):
        return 7

    def mark_offline(self, root, generation=None):
        self.marked.append((root, generation))


def _raw_photo_failing_with_libraw_io_error(tmp_path, monkeypatch, elapsed):
    """A NEF whose decode raises ``LibRawIOError`` after ``elapsed`` seconds."""
    import image_loader
    import web.media_thumbnails as media

    app, db, pid, thumb_dir = _make_app_with_real_photo(
        tmp_path, monkeypatch, filename="bird.nef",
    )

    class LibRawIOError(Exception):
        pass

    def fail_raw(*_args, **_kwargs):
        raise LibRawIOError("b'Input/output error'")

    monkeypatch.setattr(image_loader, "_load_raw", fail_raw)
    clock = iter([0.0, elapsed])
    monkeypatch.setattr(
        media, "time", type("_Clock", (), {"monotonic": staticmethod(lambda: next(clock))}),
    )
    return app, db, pid, thumb_dir


def test_serve_thumbnail_answers_503_without_reading_an_offline_volume(
    tmp_path, monkeypatch,
):
    """A missing thumbnail whose source volume is offline must not start a
    decode: the read would hold a server thread for the SMB timeout."""
    import thumbnails
    import web.media_thumbnails as media

    app, _db, pid, thumb_dir = _make_app_with_real_photo(tmp_path, monkeypatch)
    gate = _FakeVolumeGate(reachable=False)
    monkeypatch.setattr(media, "shared_volume_reachability", lambda: gate)
    decoded = []
    monkeypatch.setattr(
        thumbnails, "load_image", lambda *a, **k: decoded.append(a) or None,
    )

    resp = app.test_client().get(f"/thumbnails/{pid}.jpg")

    assert resp.status_code == 503
    assert resp.headers["Retry-After"] == str(media.VOLUME_OFFLINE_RETRY_SECONDS)
    assert resp.headers["Cache-Control"] == "no-store"
    assert decoded == []
    assert gate.checked and gate.checked[0].endswith("bird.jpg")
    assert not os.path.exists(os.path.join(thumb_dir, f"{pid}.jpg"))


def test_serve_thumbnail_uses_local_working_copy_when_volume_is_offline(
    tmp_path, monkeypatch,
):
    """An edited RAW on an offline volume still gets a thumbnail from its
    local working copy, without reading the RAW or recording a decode
    failure that would outlast the outage."""
    import thumbnails
    import web.media_thumbnails as media

    app, db, pid, thumb_dir = _make_app_with_real_photo(
        tmp_path, monkeypatch, filename="bird.nef",
    )
    photo = db.photos.get(pid)
    folder = db.folders.get(photo["folder_id"])
    raw_path = os.path.join(folder["path"], photo["filename"])
    vireo_dir = os.path.dirname(thumb_dir)
    working_dir = os.path.join(vireo_dir, "working")
    os.makedirs(working_dir, exist_ok=True)
    wc_path = os.path.join(working_dir, f"{pid}.jpg")
    Image.new("RGB", (800, 600), (20, 180, 20)).save(wc_path, "JPEG")
    db.conn.execute(
        "UPDATE photos SET working_copy_path=? WHERE id=?",
        (f"working/{pid}.jpg", pid),
    )
    db.conn.commit()
    db.set_photo_edit_recipe(pid, {"rotation": 90})
    db.commit()

    gate = _FakeVolumeGate(reachable=False)
    monkeypatch.setattr(media, "shared_volume_reachability", lambda: gate)
    real_load_image = thumbnails.load_image
    loaded_paths = []

    def recording_load(path, *args, **kwargs):
        loaded_paths.append(os.path.abspath(path))
        return real_load_image(path, *args, **kwargs)

    monkeypatch.setattr(thumbnails, "load_image", recording_load)

    resp = app.test_client().get(f"/thumbnails/{pid}.jpg")

    assert resp.status_code == 200
    assert os.path.isfile(os.path.join(thumb_dir, f"{pid}.jpg"))
    assert os.path.abspath(raw_path) not in loaded_paths
    assert os.path.abspath(wc_path) in loaded_paths
    assert gate.checked and gate.checked[0] == raw_path
    row = db.conn.execute(
        "SELECT working_copy_failed_at FROM photos WHERE id=?", (pid,),
    ).fetchone()
    assert row["working_copy_failed_at"] is None


def test_serve_thumbnail_marks_volume_offline_when_a_read_stalls(
    tmp_path, monkeypatch,
):
    """A decode that fails with an I/O error after a long wait closes the
    gate for the volume, so the rest of the folder fails fast, and does not
    record a RAW decode failure that would outlive the outage."""
    import web.media_thumbnails as media

    app, db, pid, _thumb_dir = _raw_photo_failing_with_libraw_io_error(
        tmp_path, monkeypatch, elapsed=media.STALLED_READ_SECONDS + 50,
    )
    gate = _FakeVolumeGate(reachable=True)
    monkeypatch.setattr(media, "shared_volume_reachability", lambda: gate)

    resp = app.test_client().get(f"/thumbnails/{pid}.jpg")

    assert resp.status_code == 503
    assert gate.marked == [("/Volumes/NAS", 7)]
    row = db.conn.execute(
        "SELECT working_copy_failed_at FROM photos WHERE id=?", (pid,),
    ).fetchone()
    assert row["working_copy_failed_at"] is None


def test_serve_thumbnail_keeps_volume_open_when_a_file_fails_fast(
    tmp_path, monkeypatch,
):
    """A quick I/O error is a damaged file on a healthy volume: answer 404
    for that photo and leave the volume open for every other thumbnail."""
    import web.media_thumbnails as media

    app, db, pid, _thumb_dir = _raw_photo_failing_with_libraw_io_error(
        tmp_path, monkeypatch, elapsed=0.2,
    )
    gate = _FakeVolumeGate(reachable=True)
    monkeypatch.setattr(media, "shared_volume_reachability", lambda: gate)

    resp = app.test_client().get(f"/thumbnails/{pid}.jpg")

    assert resp.status_code == 404
    assert gate.marked == []
    row = db.conn.execute(
        "SELECT working_copy_failed_at FROM photos WHERE id=?", (pid,),
    ).fetchone()
    assert row["working_copy_failed_at"] is not None


def _unedited_raw_with_dark_working_copy(tmp_path, monkeypatch):
    """A NEF whose camera image is bright and whose working copy is dark."""
    import thumbnails

    app, db, pid, thumb_dir = _make_app_with_real_photo(
        tmp_path, monkeypatch, filename="bird.nef",
    )
    working_dir = os.path.join(os.path.dirname(thumb_dir), "working")
    os.makedirs(working_dir, exist_ok=True)
    Image.new("RGB", (800, 600), (60, 60, 60)).save(
        os.path.join(working_dir, f"{pid}.jpg"), "JPEG",
    )
    db.conn.execute(
        "UPDATE photos SET working_copy_path=? WHERE id=?",
        (f"working/{pid}.jpg", pid),
    )
    db.conn.commit()
    real_load = thumbnails.load_image
    raw = {"decodes": True, "reads": 0}

    def load(path, max_size=None, **kwargs):
        if str(path).lower().endswith(".nef"):
            raw["reads"] += 1
            return Image.new("RGB", (800, 600), (210, 200, 190)) if raw["decodes"] else None
        return real_load(path, max_size=max_size, **kwargs)

    monkeypatch.setattr(thumbnails, "load_image", load)
    return app, db, pid, thumb_dir, raw


def _served_thumbnail_brightness(app, pid):
    import io

    resp = app.test_client().get(f"/thumbnails/{pid}.jpg")
    try:
        assert resp.status_code == 200
        with Image.open(io.BytesIO(resp.data)) as image:
            return image.convert("L").getpixel((10, 10))
    finally:
        resp.close()


def test_serve_thumbnail_renders_an_unedited_raw_from_the_camera_image(
    tmp_path, monkeypatch,
):
    """The working copy of a RAW is darker than the camera image the preview
    and the full-size view show, so a missing thumbnail is not rendered from it."""
    from thumbnails import CAMERA_STAMP, thumbnail_stamp

    app, _db, pid, thumb_dir, _raw = _unedited_raw_with_dark_working_copy(
        tmp_path, monkeypatch,
    )

    assert _served_thumbnail_brightness(app, pid) > 150
    assert thumbnail_stamp(os.path.join(thumb_dir, f"{pid}.jpg")) == CAMERA_STAMP


def test_serve_thumbnail_falls_back_to_a_stamped_stand_in_when_the_raw_fails(
    tmp_path, monkeypatch,
):
    from thumbnails import is_stand_in_thumbnail

    app, _db, pid, thumb_dir, raw = _unedited_raw_with_dark_working_copy(
        tmp_path, monkeypatch,
    )
    raw["decodes"] = False

    assert _served_thumbnail_brightness(app, pid) < 100
    assert is_stand_in_thumbnail(os.path.join(thumb_dir, f"{pid}.jpg"))


def test_serve_thumbnail_uses_a_stand_in_without_reading_an_offline_volume(
    tmp_path, monkeypatch,
):
    import web.media_thumbnails as media
    from thumbnails import is_stand_in_thumbnail

    app, db, pid, thumb_dir, raw = _unedited_raw_with_dark_working_copy(
        tmp_path, monkeypatch,
    )
    gate = _FakeVolumeGate(reachable=False)
    monkeypatch.setattr(media, "shared_volume_reachability", lambda: gate)

    assert _served_thumbnail_brightness(app, pid) < 100
    assert raw["reads"] == 0
    assert gate.checked and gate.checked[0].endswith("bird.nef")
    assert is_stand_in_thumbnail(os.path.join(thumb_dir, f"{pid}.jpg"))
    row = db.conn.execute(
        "SELECT working_copy_failed_at FROM photos WHERE id=?", (pid,),
    ).fetchone()
    assert row["working_copy_failed_at"] is None


def test_serve_thumbnail_keeps_serving_a_cached_stand_in(tmp_path, monkeypatch):
    """Opening a page never re-renders a stand-in: that waits for Process or
    a thumbnail recheck, so a grid of them costs no reads of the originals."""
    app, _db, pid, _thumb_dir, raw = _unedited_raw_with_dark_working_copy(
        tmp_path, monkeypatch,
    )
    raw["decodes"] = False
    assert _served_thumbnail_brightness(app, pid) < 100
    raw["decodes"] = True
    raw["reads"] = 0

    assert _served_thumbnail_brightness(app, pid) < 100
    assert raw["reads"] == 0


def test_capture_load_errors_collects_only_the_inner_block(tmp_path):
    import image_loader

    missing = str(tmp_path / "missing.jpg")
    with image_loader.capture_load_errors() as outer:
        with image_loader.capture_load_errors() as inner:
            assert image_loader.load_image(missing) is None
        assert outer == []
        assert len(inner) == 1 and isinstance(inner[0], FileNotFoundError)
        assert image_loader.load_image(missing) is None
    assert len(outer) == 1
    assert image_loader.load_image(missing) is None


def test_generate_all_finds_photos_that_moved_while_it_stepped_aside(tmp_path, db):
    """A NAS transfer can move the remaining photos to another folder."""
    from thumbnails import generate_all

    before, after = tmp_path / "staging", tmp_path / "nas"
    before.mkdir()
    folder = workspace_folders.add_folder(db, str(before))
    for name in ("a.jpg", "b.jpg", "c.jpg"):
        Image.new("RGB", (60, 40), "green").save(before / name)
        photo_ingest.add_photo(db, folder, name, ".jpg", 1000, 1.0)

    class Turn:
        checks = 0

        def wanted(self):
            self.checks += 1
            return self.checks == 2

        def checkpoint(self):
            pass

        def cancelled(self):
            return False

        def step_aside(self):
            before.rename(after)
            with db.transaction():
                db.conn.execute("UPDATE folders SET path = ? WHERE id = ?", (str(after), folder))

    progress = []
    thumbs = tmp_path / "thumbs"
    result = generate_all(db, str(thumbs), lambda *args: progress.append(args), turn=Turn())
    assert (result["generated"], result["failed"]) == (3, 0)
    assert progress == [(1, 3), (2, 3), (3, 3)]
    assert len(list(thumbs.glob("*.jpg"))) == 3
