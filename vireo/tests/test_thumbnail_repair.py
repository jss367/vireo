"""Thumbnails of unedited RAWs come from the camera image, not the working copy."""

import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

import pytest
from PIL import Image
from services import photo_ingest, workspace_folders
from wait import wait_for_job_via_runner

# The camera's embedded JPEG is bright; the highlight-preserving working copy
# of the same RAW is about a third as bright.
CAMERA = (200, 190, 180)
WORKING = (70, 65, 60)


class Library:
    """A scratch catalog with RAW originals, working copies and thumbnails."""

    def __init__(self, tmp_path, monkeypatch):
        from db import Database

        self.vireo_dir = tmp_path / "vireo"
        (self.vireo_dir / "working").mkdir(parents=True)
        self.thumb_dir = self.vireo_dir / "thumbnails"
        self.thumb_dir.mkdir()
        self.photos_dir = tmp_path / "photos"
        self.photos_dir.mkdir()
        self.db = Database(str(self.vireo_dir / "vireo.db"))
        self.folder_id = workspace_folders.add_folder(self.db, str(self.photos_dir))
        self.undecodable = set()
        self._patch_raw_decoder(monkeypatch)

    def _patch_raw_decoder(self, monkeypatch):
        import image_loader
        import thumbnails

        real_load = image_loader.load_image

        def load(path, max_size=None, **kwargs):
            if str(path).lower().endswith(".nef"):
                if not os.path.isfile(path) or os.path.basename(path) in self.undecodable:
                    return None
                return Image.new("RGB", (400, 300), CAMERA)
            return real_load(path, max_size=max_size, **kwargs)

        monkeypatch.setattr(thumbnails, "load_image", load)

    def add_raw(self, name="bird.nef", *, original=True, working_copy=True):
        path = self.photos_dir / name
        if original:
            path.write_bytes(b"raw")
        photo_id = photo_ingest.add_photo(
            self.db, self.folder_id, name, os.path.splitext(name)[1].lower(),
            1000, 1.0, width=400, height=300,
        )
        if working_copy:
            Image.new("RGB", (400, 300), WORKING).save(
                self.vireo_dir / "working" / f"{photo_id}.jpg", "JPEG",
            )
            self.db.conn.execute(
                "UPDATE photos SET working_copy_path=? WHERE id=?",
                (f"working/{photo_id}.jpg", photo_id),
            )
        self.db.conn.commit()
        return photo_id

    def thumb(self, photo_id):
        return str(self.thumb_dir / f"{photo_id}.jpg")

    def write_thumbnail(self, photo_id, color, comment=None):
        options = {"comment": comment} if comment else {}
        Image.new("RGB", (400, 300), color).save(self.thumb(photo_id), "JPEG", **options)
        with self.db.transaction():
            self.db.photos.set_thumb_path(photo_id, f"{photo_id}.jpg")

    def brightness(self, photo_id):
        with Image.open(self.thumb(photo_id)) as image:
            return image.convert("L").getpixel((10, 10))

    def run_pass(self, **kwargs):
        from thumbnail_repair import replace_stand_in_thumbnails

        return replace_stand_in_thumbnails(
            self.db, str(self.thumb_dir), str(self.vireo_dir),
            size=400, quality=85, **kwargs,
        )

    def pass_state(self):
        from thumbnail_repair import PASS_KEY

        return self.db.meta.get(PASS_KEY)


@pytest.fixture
def library(tmp_path, monkeypatch):
    lib = Library(tmp_path, monkeypatch)
    yield lib
    lib.db.close()


def _is_bright(value):
    return value > 150


def test_generate_all_renders_an_unedited_raw_from_the_camera_image(library):
    from thumbnails import CAMERA_STAMP, generate_all, thumbnail_stamp

    photo_id = library.add_raw()

    result = generate_all(
        library.db, str(library.thumb_dir), vireo_dir=str(library.vireo_dir),
    )

    assert result["generated"] == 1
    assert _is_bright(library.brightness(photo_id))
    assert thumbnail_stamp(library.thumb(photo_id)) == CAMERA_STAMP


def test_generate_all_stamps_the_working_copy_stand_in_when_the_original_is_gone(library):
    from thumbnails import STAND_IN_STAMP, generate_all, thumbnail_stamp

    photo_id = library.add_raw(original=False)

    result = generate_all(
        library.db, str(library.thumb_dir), vireo_dir=str(library.vireo_dir),
    )

    assert result["generated"] == 1
    assert not _is_bright(library.brightness(photo_id))
    assert thumbnail_stamp(library.thumb(photo_id)) == STAND_IN_STAMP


def test_generate_all_falls_back_to_the_working_copy_when_the_raw_cannot_be_decoded(library):
    from thumbnails import generate_all, is_stand_in_thumbnail

    library.undecodable.add("bird.nef")
    photo_id = library.add_raw()

    result = generate_all(
        library.db, str(library.thumb_dir), vireo_dir=str(library.vireo_dir),
    )

    assert result == {"generated": 1, "skipped": 0, "failed": 0, "summary": "1 new"}
    assert is_stand_in_thumbnail(library.thumb(photo_id))


def test_a_render_of_the_original_replaces_a_stand_in_but_not_the_reverse(library):
    from thumbnails import (
        CAMERA_STAMP,
        generate_thumbnail,
        is_stand_in_thumbnail,
        thumbnail_stamp,
    )

    photo_id = library.add_raw()
    original = str(library.photos_dir / "bird.nef")
    working_copy = str(library.vireo_dir / "working" / f"{photo_id}.jpg")
    cache = str(library.thumb_dir)

    generate_thumbnail(photo_id, working_copy, cache, original_path=original)
    assert is_stand_in_thumbnail(library.thumb(photo_id))

    generate_thumbnail(photo_id, original, cache)
    assert thumbnail_stamp(library.thumb(photo_id)) == CAMERA_STAMP
    assert _is_bright(library.brightness(photo_id))

    # A later fallback must not put the darker picture back.
    generate_thumbnail(photo_id, working_copy, cache, original_path=original)
    assert thumbnail_stamp(library.thumb(photo_id)) == CAMERA_STAMP
    assert _is_bright(library.brightness(photo_id))


def test_a_thumbnail_that_inherited_a_working_copy_frame_stamp_is_a_stand_in(library):
    from thumbnails import is_stand_in_thumbnail

    photo_id = library.add_raw()
    library.write_thumbnail(photo_id, WORKING, comment=b"vireo-frame:6611e6a1")

    assert is_stand_in_thumbnail(library.thumb(photo_id))


def test_pass_replaces_a_stamped_stand_in_from_the_original(library):
    from thumbnails import CAMERA_STAMP, STAND_IN_STAMP, thumbnail_stamp

    photo_id = library.add_raw()
    library.write_thumbnail(photo_id, WORKING, comment=STAND_IN_STAMP)

    result = library.run_pass()

    assert (result["checked"], result["replaced"]) == (1, 1)
    assert result["noop"] is False
    assert "re-rendered 1 from the camera image" in result["summary"]
    assert _is_bright(library.brightness(photo_id))
    assert thumbnail_stamp(library.thumb(photo_id)) == CAMERA_STAMP
    assert not os.path.exists(str(library.thumb_dir / f"{photo_id}_rerender.jpg"))
    assert library.pass_state() == "done"


def test_first_pass_compares_unstamped_thumbnails_with_their_originals(library):
    """An unstamped thumbnail whose working copy is long evicted is still found."""
    dark = library.add_raw("dark.nef", working_copy=False)
    library.write_thumbnail(dark, WORKING)
    fine = library.add_raw("fine.nef", working_copy=False)
    library.write_thumbnail(fine, CAMERA)
    before = os.stat(library.thumb(fine))

    result = library.run_pass()

    assert (result["checked"], result["replaced"]) == (2, 1)
    assert _is_bright(library.brightness(dark))
    after = os.stat(library.thumb(fine))
    assert (after.st_mtime_ns, after.st_size) == (before.st_mtime_ns, before.st_size)
    assert library.pass_state() == "done"


def _count_raw_reads(library, monkeypatch):
    import thumbnails

    load = thumbnails.load_image
    reads = []

    def counting(path, max_size=None, **kwargs):
        if str(path).lower().endswith(".nef"):
            reads.append(os.path.basename(path))
        return load(path, max_size=max_size, **kwargs)

    monkeypatch.setattr(thumbnails, "load_image", counting)
    return reads


def test_a_differing_sample_has_the_whole_group_compared(library, monkeypatch):
    photo_ids = [library.add_raw(f"{n:02d}.nef", working_copy=False) for n in range(8)]
    for photo_id in photo_ids[:-1]:
        library.write_thumbnail(photo_id, WORKING)
    library.write_thumbnail(photo_ids[-1], CAMERA)
    untouched = os.stat(library.thumb(photo_ids[-1])).st_mtime_ns
    reads = _count_raw_reads(library, monkeypatch)

    result = library.run_pass()

    assert result["replaced"] == 7
    assert sorted(reads) == [f"{n:02d}.nef" for n in range(8)]
    assert all(_is_bright(library.brightness(photo_id)) for photo_id in photo_ids)
    assert os.stat(library.thumb(photo_ids[-1])).st_mtime_ns == untouched


def test_matching_samples_leave_the_group_alone(library, monkeypatch):
    photo_ids = [library.add_raw(f"{n:02d}.nef", working_copy=False) for n in range(8)]
    for photo_id in photo_ids:
        library.write_thumbnail(photo_id, CAMERA)
    reads = _count_raw_reads(library, monkeypatch)

    result = library.run_pass()

    assert result["replaced"] == 0
    assert result["noop"] is True
    assert reads == ["00.nef", "04.nef", "07.nef"]
    assert "none show a working copy" in result["summary"]


def test_thumbnail_sizes_in_one_folder_are_judged_separately(library, monkeypatch):
    """Two generators wrote the folder: only the size that differs is redone."""
    small = library.add_raw("small.nef", working_copy=False)
    Image.new("RGB", (300, 225), CAMERA).save(library.thumb(small), "JPEG")
    large = library.add_raw("large.nef", working_copy=False)
    library.write_thumbnail(large, WORKING)
    with library.db.transaction():
        library.db.photos.set_thumb_path(small, f"{small}.jpg")

    result = library.run_pass()

    assert result["replaced"] == 1
    with Image.open(library.thumb(small)) as image:
        assert image.size == (300, 225)
    assert _is_bright(library.brightness(large))


def test_sample_rows_spread_over_a_large_group():
    from thumbnail_repair import sample_rows

    rows = list(range(1000))
    sample = sample_rows(rows)

    assert len(sample) == 10
    assert (sample[0], sample[-1]) == (0, 999)
    assert sample_rows([1, 2]) == [1, 2]


def test_later_passes_read_stamps_only(library, monkeypatch):
    photo_id = library.add_raw()
    library.write_thumbnail(photo_id, CAMERA)
    library.run_pass()
    reads = _count_raw_reads(library, monkeypatch)

    result = library.run_pass()

    assert reads == []
    assert (result["checked"], result["replaced"]) == (1, 0)


def test_a_missing_original_leaves_the_stand_in(library):
    from thumbnails import STAND_IN_STAMP, is_stand_in_thumbnail

    photo_id = library.add_raw(original=False)
    library.write_thumbnail(photo_id, WORKING, comment=STAND_IN_STAMP)

    result = library.run_pass()

    assert (result["replaced"], result["missing"], result["waiting"]) == (0, 1, 0)
    assert "1 still show the darker working copy because the original file is missing" in result["summary"]
    assert "Recheck thumbnails on the Storage page" in result["summary"]
    assert is_stand_in_thumbnail(library.thumb(photo_id))
    # A missing file is not waiting for a drive, so startup stops looking.
    assert library.pass_state() == "done"


def test_a_group_without_a_readable_original_is_reported_unverified(library):
    photo_id = library.add_raw(original=False)
    library.write_thumbnail(photo_id, WORKING)

    result = library.run_pass()

    assert (result["replaced"], result["unverified"]) == (0, 1)
    assert "1 older thumbnails could not be compared with their originals" in result["summary"]
    assert result["noop"] is True


def test_a_recheck_compares_an_unverified_group_once_its_original_is_back(library):
    """No drive is awaited, so startup stops, but Recheck must still look."""
    import thumbnail_repair

    photo_id = library.add_raw(original=False, working_copy=False)
    library.write_thumbnail(photo_id, WORKING)

    assert library.run_pass()["unverified"] == 1
    assert thumbnail_repair._pass_record(library.db) == (1, {library.folder_id}, False)
    assert not thumbnail_repair.startup_pass_due(library.db)

    (library.photos_dir / "bird.nef").write_bytes(b"raw")
    result = library.run_pass()

    assert (result["replaced"], result["unverified"]) == (1, 0)
    assert _is_bright(library.brightness(photo_id))
    assert library.pass_state() == "done"


def test_another_original_stands_in_for_a_sample_that_cannot_be_read(
    library, monkeypatch,
):
    """Five thumbnails are sampled at the first, middle and last."""
    photo_ids = [
        library.add_raw(f"{index}.nef", original=index == 1, working_copy=False)
        for index in range(5)
    ]
    for photo_id in photo_ids:
        library.write_thumbnail(photo_id, WORKING)
    reads = _count_raw_reads(library, monkeypatch)

    result = library.run_pass()

    assert reads == ["1.nef"]
    assert (result["replaced"], result["unverified"]) == (1, 4)
    assert _is_bright(library.brightness(photo_ids[1]))


def test_a_stand_in_found_by_sampling_is_stamped_when_its_original_fails(library):
    """Later passes read stamps only, so the stamp is what keeps it findable."""
    from thumbnails import is_stand_in_thumbnail

    first = library.add_raw("a.nef", working_copy=False)
    gone = library.add_raw("b.nef", original=False, working_copy=False)
    for photo_id in (first, gone):
        library.write_thumbnail(photo_id, WORKING)

    result = library.run_pass()

    assert (result["replaced"], result["unverified"]) == (1, 1)
    assert is_stand_in_thumbnail(library.thumb(gone))
    assert not _is_bright(library.brightness(gone))


def _volume(monkeypatch, reachable):
    import thumbnail_repair

    monkeypatch.setattr(
        thumbnail_repair.VolumeReachability, "check",
        lambda self, path: ("/Volumes/Archive", reachable["answer"]),
    )


def test_an_unreachable_drive_keeps_the_startup_pass_open_for_a_few_launches(
    library, monkeypatch,
):
    import thumbnail_repair
    from thumbnails import STAND_IN_STAMP, is_stand_in_thumbnail

    photo_id = library.add_raw()
    library.write_thumbnail(photo_id, WORKING, comment=STAND_IN_STAMP)
    reachable = {"answer": False}
    _volume(monkeypatch, reachable)

    result = library.run_pass()

    assert (result["replaced"], result["waiting"]) == (0, 1)
    assert "because their drive is not connected" in result["summary"]
    assert is_stand_in_thumbnail(library.thumb(photo_id))
    assert thumbnail_repair.startup_pass_due(library.db)

    library.run_pass()
    library.run_pass()
    assert thumbnail_repair._pass_record(library.db)[0] == thumbnail_repair.STARTUP_PASS_LIMIT
    assert not thumbnail_repair.startup_pass_due(library.db)

    reachable["answer"] = True
    result = library.run_pass()
    assert result["replaced"] == 1
    assert library.pass_state() == "done"


def test_only_folders_left_uncompared_are_compared_again(library, monkeypatch):
    import thumbnail_repair

    photo_id = library.add_raw(working_copy=False)
    library.write_thumbnail(photo_id, WORKING)
    reachable = {"answer": False}
    _volume(monkeypatch, reachable)

    result = library.run_pass()

    assert (result["replaced"], result["unverified"]) == (0, 1)
    assert thumbnail_repair._pass_record(library.db) == (1, {library.folder_id}, True)

    other_dir = library.photos_dir.parent / "other"
    other_dir.mkdir()
    other_folder = workspace_folders.add_folder(library.db, str(other_dir))
    (other_dir / "late.nef").write_bytes(b"raw")
    late = photo_ingest.add_photo(library.db, other_folder, "late.nef", ".nef", 1000, 1.0)
    library.write_thumbnail(late, WORKING)
    reachable["answer"] = True
    reads = _count_raw_reads(library, monkeypatch)

    result = library.run_pass()

    assert reads == ["bird.nef"]
    assert result["replaced"] == 1
    assert _is_bright(library.brightness(photo_id))
    assert library.pass_state() == "done"


def test_an_undecodable_original_is_reported_and_marked(library):
    from thumbnails import STAND_IN_STAMP

    library.undecodable.add("bird.nef")
    photo_id = library.add_raw()
    library.write_thumbnail(photo_id, WORKING, comment=STAND_IN_STAMP)

    result = library.run_pass()

    assert (result["replaced"], result["undecodable"]) == (0, 1)
    assert "because the original could not be decoded" in result["summary"]
    row = library.db.conn.execute(
        "SELECT working_copy_failed_source FROM photos WHERE id=?", (photo_id,),
    ).fetchone()
    assert row["working_copy_failed_source"] == "source"
    # The marker answers the next pass without another decode.
    assert library.run_pass()["undecodable"] == 1


def _failing_reads(library, monkeypatch, on_read=None):
    """Make every RAW read fail with an I/O error; returns the names read."""
    import image_loader
    import thumbnails
    from thumbnails import STAND_IN_STAMP

    photo_ids = [library.add_raw("a.nef"), library.add_raw("b.nef")]
    for photo_id in photo_ids:
        library.write_thumbnail(photo_id, WORKING, comment=STAND_IN_STAMP)
    reads = []

    def failing(path, max_size=None, **kwargs):
        reads.append(os.path.basename(path))
        if on_read is not None:
            on_read()
        image_loader._note_load_error(OSError(5, "Input/output error"))
        return None

    monkeypatch.setattr(thumbnails, "load_image", failing)
    return photo_ids, reads


def _failed_at(library, photo_id):
    return library.db.conn.execute(
        "SELECT working_copy_failed_at FROM photos WHERE id=?", (photo_id,),
    ).fetchone()["working_copy_failed_at"]


def test_a_stalled_read_stops_reading_that_drive_for_the_pass(library, monkeypatch):
    import thumbnail_repair

    _volume(monkeypatch, {"answer": True})
    monkeypatch.setattr(thumbnail_repair, "STALLED_READ_SECONDS", 0.0)
    (first, _second), reads = _failing_reads(library, monkeypatch)

    result = library.run_pass()

    assert reads == ["a.nef"]
    assert (result["waiting"], result["undecodable"]) == (2, 0)
    assert _failed_at(library, first) is None


def test_a_read_that_fails_as_its_drive_drops_stops_reading_that_drive(
    library, monkeypatch,
):
    reachable = {"answer": True}
    _volume(monkeypatch, reachable)
    (first, _second), reads = _failing_reads(
        library, monkeypatch, on_read=lambda: reachable.update(answer=False),
    )

    result = library.run_pass()

    assert reads == ["a.nef"]
    assert (result["waiting"], result["undecodable"]) == (2, 0)
    assert _failed_at(library, first) is None


def test_a_damaged_raw_on_a_connected_drive_does_not_stop_the_others(
    library, monkeypatch,
):
    """libraw reports a truncated file as an I/O error, and at once."""
    _volume(monkeypatch, {"answer": True})
    (first, second), reads = _failing_reads(library, monkeypatch)

    result = library.run_pass()

    assert reads == ["a.nef", "b.nef"]
    assert (result["waiting"], result["undecodable"]) == (0, 2)
    assert _failed_at(library, first) is not None
    assert _failed_at(library, second) is not None
    assert library.pass_state() == "done"


def test_a_pass_started_while_another_runs_does_nothing_and_says_so(library):
    """The startup job and an explicit recheck share scratch files and the record."""
    import thumbnail_repair
    from thumbnails import STAND_IN_STAMP, is_stand_in_thumbnail

    photo_id = library.add_raw()
    library.write_thumbnail(photo_id, WORKING, comment=STAND_IN_STAMP)

    with thumbnail_repair._PASS_LOCK:
        result = library.run_pass()

    assert (result["busy"], result["replaced"], result["noop"]) == (True, 0, True)
    assert "Another job is already checking RAW thumbnails" in result["summary"]
    assert is_stand_in_thumbnail(library.thumb(photo_id))
    assert library.pass_state() is None

    result = library.run_pass()
    assert (result["busy"], result["replaced"]) == (False, 1)


def test_pass_skips_edited_and_non_raw_photos(library):
    from thumbnails import STAND_IN_STAMP, is_stand_in_thumbnail

    edited = library.add_raw("edited.nef")
    library.write_thumbnail(edited, WORKING, comment=STAND_IN_STAMP)
    library.db.set_photo_edit_recipe(edited, {"rotation": 90}, verify_workspace=False)
    library.db.commit()
    jpeg = photo_ingest.add_photo(library.db, library.folder_id, "shot.jpg", ".jpg", 1000, 1.0)
    library.write_thumbnail(jpeg, WORKING, comment=STAND_IN_STAMP)

    result = library.run_pass()

    assert (result["checked"], result["replaced"]) == (0, 0)
    assert is_stand_in_thumbnail(library.thumb(edited))
    assert is_stand_in_thumbnail(library.thumb(jpeg))


def test_a_cancelled_pass_records_nothing(library):
    from thumbnails import STAND_IN_STAMP

    photo_id = library.add_raw()
    library.write_thumbnail(photo_id, WORKING, comment=STAND_IN_STAMP)
    calls = iter([False, True])

    result = library.run_pass(cancel_check=lambda: next(calls, True))

    assert result["cancelled"] is True
    assert result["noop"] is False
    assert "stopped before the rest were checked" in result["summary"]
    assert library.pass_state() is None
    assert not _is_bright(library.brightness(photo_id))


def test_progress_reports_settled_thumbnails(library):
    from thumbnails import STAND_IN_STAMP

    for name in ("a.nef", "b.nef"):
        library.write_thumbnail(library.add_raw(name), WORKING, comment=STAND_IN_STAMP)
    seen = []

    library.run_pass(progress_callback=lambda *counts: seen.append(counts))

    assert seen == [(0, 2, 0), (1, 2, 1), (2, 2, 2)]


def _stand_in_for_client_photo(app, db, pid):
    """Turn ``client_with_photo``'s JPEG into a RAW with a stand-in thumbnail."""
    from thumbnails import STAND_IN_STAMP

    folder = db.conn.execute(
        "SELECT f.path FROM folders f JOIN photos p ON p.folder_id = f.id WHERE p.id=?",
        (pid,),
    ).fetchone()["path"]
    os.rename(os.path.join(folder, "test.jpg"), os.path.join(folder, "test.nef"))
    db.conn.execute("UPDATE photos SET filename='test.nef', extension='.nef' WHERE id=?", (pid,))
    db.conn.commit()
    thumb = os.path.join(app.config["THUMB_CACHE_DIR"], f"{pid}.jpg")
    Image.new("RGB", (400, 300), WORKING).save(thumb, "JPEG", comment=STAND_IN_STAMP)
    with db.transaction():
        db.photos.set_thumb_path(pid, f"{pid}.jpg")
    return thumb


def _decode_nef_as_camera_image(monkeypatch):
    import thumbnails

    real_load = thumbnails.load_image

    def load(path, max_size=None, **kwargs):
        if str(path).lower().endswith(".nef"):
            return Image.new("RGB", (400, 300), CAMERA)
        return real_load(path, max_size=max_size, **kwargs)

    monkeypatch.setattr(thumbnails, "load_image", load)


def test_startup_pass_runs_as_a_system_job_until_it_finishes(client_with_photo, monkeypatch):
    from thumbnails import CAMERA_STAMP, thumbnail_stamp

    app, db, pid = client_with_photo
    thumb = _stand_in_for_client_photo(app, db, pid)
    _decode_nef_as_camera_image(monkeypatch)

    app._kickoff_stand_in_thumbnail_pass()
    jobs = [j for j in app._job_runner.list_jobs() if j["type"] == "thumbnail-camera-rendering"]
    assert len(jobs) == 1
    job = wait_for_job_via_runner(app._job_runner, jobs[0]["id"], wait_for_history=True)

    assert job["status"] == "completed", job
    assert job["origin"] == "system"
    assert job["result"]["replaced"] == 1
    assert thumbnail_stamp(thumb) == CAMERA_STAMP

    app._kickoff_stand_in_thumbnail_pass()
    jobs = [j for j in app._job_runner.list_jobs() if j["type"] == "thumbnail-camera-rendering"]
    assert [j["id"] for j in jobs] == [job["id"]]


@pytest.mark.parametrize("action", ["resume", "cancel"])
@pytest.mark.parametrize("startup", [True, False])
def test_pause_before_rendering_next_thumbnail(client_with_photo, monkeypatch, startup, action):
    import threading

    from testing.waits import synchronization_timeout
    from thumbnails import CAMERA_STAMP, STAND_IN_STAMP, thumbnail_stamp

    app, db, pid = client_with_photo
    thumb = _stand_in_for_client_photo(app, db, pid)
    _decode_nef_as_camera_image(monkeypatch)
    runner = app._job_runner
    client = app.test_client()
    entered, release = threading.Event(), threading.Event()
    push = runner.push_event

    def before_render(job_id, event, data):
        push(job_id, event, data)
        if event == "progress" and "re-rendered" in data.get("phase", "") and data["current"] == 0:
            entered.set()
            assert release.wait(synchronization_timeout(10))

    monkeypatch.setattr(runner, "push_event", before_render)
    if startup:
        app._kickoff_stand_in_thumbnail_pass()
        job_id = next(j["id"] for j in runner.list_jobs() if j["type"] == "thumbnail-camera-rendering")
    else:
        job_id = client.post("/api/thumbnail-cache/recheck").json["job_id"]
    try:
        assert entered.wait(synchronization_timeout(5))
        assert client.post(f"/api/jobs/{job_id}/pause").status_code == 200
        release.set()
        job = wait_for_job_via_runner(runner, job_id, terminal=("paused",), timeout=5)
        assert job["pausable"] and not job.get("pause_unavailable_reason")
        assert thumbnail_stamp(thumb) == STAND_IN_STAMP
        if not startup:
            # Joining a paused recheck must never park the request thread.
            with monkeypatch.context() as patch:
                def unexpected_wait(*args, **kwargs):
                    pytest.fail("Joining a job consulted a blocking pause checkpoint")
                patch.setattr(runner, "is_cancelled", unexpected_wait)
                assert client.post("/api/thumbnail-cache/recheck").json == {"job_id": job_id, "joined": True}
        assert client.post(f"/api/jobs/{job_id}/{action}").status_code == 200
        finished = wait_for_job_via_runner(runner, job_id)
        assert finished["status"] == ("completed" if action == "resume" else "cancelled")
        assert thumbnail_stamp(thumb) == (CAMERA_STAMP if action == "resume" else STAND_IN_STAMP)
    finally:
        release.set()
        runner.cancel_job(job_id)


def test_explicit_recheck_also_replaces_stand_ins(client_with_photo, monkeypatch):
    from thumbnails import CAMERA_STAMP, thumbnail_stamp

    app, db, pid = client_with_photo
    thumb = _stand_in_for_client_photo(app, db, pid)
    _decode_nef_as_camera_image(monkeypatch)

    response = app.test_client().post("/api/thumbnail-cache/recheck")
    job = wait_for_job_via_runner(app._job_runner, response.json["job_id"], wait_for_history=True)

    assert job["status"] == "completed", job
    assert job["result"]["checked"] == 1
    assert job["result"]["stand_ins"]["replaced"] == 1
    assert "re-rendered 1 from the camera image" in job["result"]["summary"]
    assert thumbnail_stamp(thumb) == CAMERA_STAMP


def test_pass_leaves_a_photo_edited_after_the_rows_were_listed(library, monkeypatch):
    """The pass lists its rows once; an edit made since owns the thumbnail."""
    import thumbnail_repair
    from thumbnails import STAND_IN_STAMP, is_stand_in_thumbnail

    photo_id = library.add_raw()
    library.write_thumbnail(photo_id, WORKING, comment=STAND_IN_STAMP)
    real_collect = thumbnail_repair._StandInPass.collect

    def collect_then_edit(self, rows, compare_folders, cancel_check):
        collected = real_collect(self, rows, compare_folders, cancel_check)
        library.db.set_photo_edit_recipe(photo_id, {"rotation": 90}, verify_workspace=False)
        library.db.commit()
        return collected

    monkeypatch.setattr(thumbnail_repair._StandInPass, "collect", collect_then_edit)
    result = library.run_pass()

    assert result["replaced"] == 0
    assert is_stand_in_thumbnail(library.thumb(photo_id))


def test_pass_removes_a_thumbnail_published_for_a_row_that_changed(library, monkeypatch):
    """A row id reused during the render must not keep the old file's pixels."""
    import thumbnail_repair
    from thumbnails import STAND_IN_STAMP

    photo_id = library.add_raw()
    library.write_thumbnail(photo_id, WORKING, comment=STAND_IN_STAMP)
    real_replace = thumbnail_repair.replace_file

    def replace_then_reuse_id(src, dst):
        real_replace(src, dst)
        library.db.conn.execute("UPDATE photos SET filename='other.nef' WHERE id=?", (photo_id,))
        library.db.conn.commit()

    monkeypatch.setattr(thumbnail_repair, "replace_file", replace_then_reuse_id)
    result = library.run_pass()

    assert result["replaced"] == 0
    assert not os.path.exists(library.thumb(photo_id))
