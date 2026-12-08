import json
import os
import sys
from pathlib import Path

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

import pytest
from db import Database
from PIL import Image
from services import photo_ingest, workspace_folders


@pytest.fixture
def app_and_db(tmp_path, monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path))
    import config as cfg
    from app import create_app

    cfg.CONFIG_PATH = str(tmp_path / "config.json")
    db_path = str(tmp_path / "test.db")
    thumb_dir = str(tmp_path / "thumbs")
    os.makedirs(thumb_dir)

    db = Database(db_path)
    ws_id = db.ensure_default_workspace()
    db.commit()
    db.set_active_workspace(ws_id)
    fid = workspace_folders.add_folder(db, str(tmp_path / "library"), name="library")

    app = create_app(db_path=db_path, thumb_cache_dir=thumb_dir)
    return app, db, fid


def parse_sse_events(response_data):
    """Parse SSE events from raw response bytes."""
    text = response_data.decode("utf-8")
    events = []
    for block in text.split("\n\n"):
        for line in block.strip().split("\n"):
            if line.startswith("data: "):
                events.append(json.loads(line[6:]))
    return events


@pytest.mark.parametrize("verify_by_hash", [False, True])
@pytest.mark.parametrize("skip_duplicates", [False, True])
@pytest.mark.parametrize("with_destination", [False, True])
def test_capture_dates_share_duplicate_preparation_reads(
        app_and_db, tmp_path, monkeypatch, verify_by_hash, skip_duplicates, with_destination):
    from datetime import datetime

    import import_dedup

    app, _, _ = app_and_db
    dated = tmp_path / "dated.jpg"
    unknown = tmp_path / "unknown.jpg"
    dated.write_bytes(b"dated")
    unknown.write_bytes(b"unknown")
    batches = []

    def capture_times(paths):
        batches.append(list(paths))
        return {path: datetime(2026, 8, 9, 23, 59) if path == dated else None for path in paths}

    monkeypatch.setattr(import_dedup, "source_capture_timestamps", capture_times)
    response = app.test_client().post("/api/import/check-duplicates", json={
        "paths": [str(dated), str(unknown)],
        "verify_by_hash": verify_by_hash,
        "skip_duplicates": skip_duplicates,
        "include_capture_dates": True,
        **({"destination": str(tmp_path / "archive")} if with_destination else {}),
    })
    assert response.status_code == 200
    events = parse_sse_events(response.data)
    dates = {}
    for event in events:
        dates.update(event.get("capture_dates", {}))
    assert dates == {str(dated): "2026-08-09", str(unknown): None}
    assert batches == [[dated, unknown]]
    assert events[-1]["done"] is True


def test_check_duplicates_marks_known_hashes(app_and_db, tmp_path):
    """Files whose hash exists in DB are reported as duplicates."""
    app, db, fid = app_and_db

    # Create an image that exists in the "library" (scanned, hash in DB)
    library_dir = tmp_path / "library"
    library_dir.mkdir(exist_ok=True)
    img = Image.new("RGB", (50, 50), color="red")
    img.save(str(library_dir / "existing.jpg"))

    # Scan to populate file_hash
    from scanner import scan
    scan(str(library_dir), db)

    # Create source folder with a duplicate and a new file
    source = tmp_path / "source"
    source.mkdir()
    img.save(str(source / "duplicate.jpg"))  # Same content = same hash
    Image.new("RGB", (50, 50), color="blue").save(str(source / "unique.jpg"))

    client = app.test_client()
    resp = client.post("/api/import/check-duplicates", json={
        "paths": [str(source / "duplicate.jpg"), str(source / "unique.jpg")],
    })
    assert resp.status_code == 200

    events = parse_sse_events(resp.data)
    # Find the done event
    done = [e for e in events if e.get("done")]
    assert len(done) == 1
    assert done[0]["duplicate_count"] == 1

    # Collect all duplicate paths across batch events
    all_duplicates = []
    for e in events:
        if "duplicates" in e:
            all_duplicates.extend(e["duplicates"])
    assert str(source / "duplicate.jpg") in all_duplicates
    assert str(source / "unique.jpg") not in all_duplicates


def test_check_duplicates_metadata_match_without_hashing(
    app_and_db, tmp_path, monkeypatch
):
    """A cataloged (filename, size, capture time) twin is flagged as a
    duplicate without any content read — the default heuristic mode."""
    from datetime import datetime

    from PIL.ExifTags import Base as ExifBase

    app, db, fid = app_and_db

    source = tmp_path / "source"
    source.mkdir()
    img = Image.new("RGB", (50, 50), color="red")
    exif = img.getexif()
    exif[ExifBase.DateTimeOriginal] = "2026:05:01 10:15:30"
    img.save(str(source / "IMG_0001.jpg"), exif=exif)

    photo_ingest.add_photo(
        db, folder_id=fid,
        filename="IMG_0001.jpg",
        extension=".jpg",
        file_size=os.path.getsize(str(source / "IMG_0001.jpg")),
        file_mtime=1.0,
        timestamp=datetime(2026, 5, 1, 10, 15, 30).isoformat(),
    )

    import import_dedup

    def _boom(path, *a, **kw):
        raise AssertionError(f"content hash computed for {path}")

    monkeypatch.setattr(import_dedup, "compute_file_hash", _boom)

    client = app.test_client()
    resp = client.post("/api/import/check-duplicates", json={
        "paths": [str(source / "IMG_0001.jpg")],
    })
    events = parse_sse_events(resp.data)
    done = [e for e in events if e.get("done")]
    assert done[0]["duplicate_count"] == 1


def test_check_duplicates_verify_by_hash_flag(app_and_db, tmp_path):
    """verify_by_hash=true restores exact content matching — a renamed
    duplicate the heuristic treats as new is flagged."""
    from datetime import datetime

    from PIL.ExifTags import Base as ExifBase

    app, db, fid = app_and_db
    from scanner import compute_file_hash

    source = tmp_path / "source"
    source.mkdir()
    img = Image.new("RGB", (50, 50), color="red")
    exif = img.getexif()
    exif[ExifBase.DateTimeOriginal] = "2026:05:01 10:15:30"
    img.save(str(source / "renamed.jpg"), exif=exif)

    photo_ingest.add_photo(
        db, folder_id=fid,
        filename="IMG_0001.jpg",
        extension=".jpg",
        file_size=os.path.getsize(str(source / "renamed.jpg")),
        file_mtime=1.0,
        timestamp=datetime(2026, 5, 1, 10, 15, 30).isoformat(),
        file_hash=compute_file_hash(str(source / "renamed.jpg")),
    )

    client = app.test_client()
    resp = client.post("/api/import/check-duplicates", json={
        "paths": [str(source / "renamed.jpg")],
    })
    done = [e for e in parse_sse_events(resp.data) if e.get("done")]
    assert done[0]["duplicate_count"] == 0  # heuristic: filename mismatch

    resp = client.post("/api/import/check-duplicates", json={
        "paths": [str(source / "renamed.jpg")],
        "verify_by_hash": True,
    })
    done = [e for e in parse_sse_events(resp.data) if e.get("done")]
    assert done[0]["duplicate_count"] == 1


def test_check_duplicates_no_paths(app_and_db):
    """Returns error when no paths provided."""
    app, _, _ = app_and_db
    client = app.test_client()
    resp = client.post("/api/import/check-duplicates", json={"paths": []})
    assert resp.status_code == 400


def test_check_duplicates_all_new(app_and_db, tmp_path):
    """When no files match DB hashes, duplicate_count is 0."""
    app, db, fid = app_and_db

    source = tmp_path / "source"
    source.mkdir()
    Image.new("RGB", (50, 50), color="green").save(str(source / "new1.jpg"))
    Image.new("RGB", (50, 50), color="yellow").save(str(source / "new2.jpg"))

    client = app.test_client()
    resp = client.post("/api/import/check-duplicates", json={
        "paths": [str(source / "new1.jpg"), str(source / "new2.jpg")],
    })

    events = parse_sse_events(resp.data)
    done = [e for e in events if e.get("done")]
    assert len(done) == 1
    assert done[0]["duplicate_count"] == 0


def test_check_duplicates_progress_events_are_monotonic(
    app_and_db, tmp_path
):
    """Progress events report a strictly increasing ``checked`` and the
    correct ``total`` on every event, and the final progress event lands on
    ``checked == total`` before ``done`` (so the client's percentage never
    regresses and always finishes at 100%)."""
    app, _db, _fid = app_and_db

    source = tmp_path / "source"
    source.mkdir()
    paths = []
    for index, color in enumerate(("red", "green", "blue"), 1):
        path = source / f"new{index}.jpg"
        Image.new("RGB", (50, 50), color=color).save(str(path))
        paths.append(str(path))

    resp = app.test_client().post(
        "/api/import/check-duplicates", json={"paths": paths}
    )
    events = parse_sse_events(resp.data)
    # Prep-phase heartbeats carry ``preparing``/``total`` but no
    # ``checked``; the per-file progress events are the ones this
    # monotonicity contract is about, so filter to those.
    progress = [
        event for event in events
        if not event.get("done") and "checked" in event
    ]

    assert progress, "at least one progress event must precede done"
    checked_values = [event["checked"] for event in progress]
    assert checked_values == sorted(set(checked_values)), (
        "checked must strictly increase across progress events"
    )
    assert all(event["total"] == 3 for event in progress)
    assert progress[-1]["checked"] == 3, (
        "the final progress event before done must always land on total"
    )


def test_check_duplicates_slow_check_yields_per_file(
    app_and_db, tmp_path, monkeypatch
):
    """When a per-file check exceeds the flush window, each file gets its
    own event so an aborted preview stops within one file's worth of work
    (rather than draining a fixed batch first)."""
    import web.imports as vireo_app

    app, _db, _fid = app_and_db

    source = tmp_path / "source"
    source.mkdir()
    paths = []
    for index, color in enumerate(("red", "green", "blue"), 1):
        path = source / f"new{index}.jpg"
        Image.new("RGB", (50, 50), color=color).save(str(path))
        paths.append(str(path))

    # Zero flush window → every completed file crosses the threshold and
    # gets its own event, exercising the bounded-cancellation guarantee the
    # SSE loop was designed for.
    monkeypatch.setattr(
        vireo_app, "DUPLICATE_CHECK_FLUSH_INTERVAL_SECONDS", 0.0
    )

    resp = app.test_client().post(
        "/api/import/check-duplicates", json={"paths": paths}
    )
    progress = [
        event for event in parse_sse_events(resp.data)
        if not event.get("done") and "checked" in event
    ]

    assert [event["checked"] for event in progress] == [1, 2, 3]
    assert all(event["total"] == 3 for event in progress)


def test_check_duplicates_prep_phase_yields_between_batches(
    app_and_db, tmp_path, monkeypatch
):
    """Metadata prep runs in bounded batches with a heartbeat between
    each. A single upfront prepare() would leave the WSGI layer unable
    to notice a superseded browser request during the (potentially long)
    EXIF-batching phase — chunking with a yield puts a cancellation
    point every prep-batch worth of I/O."""
    import web.imports as vireo_app

    app, _db, _fid = app_and_db

    source = tmp_path / "source"
    source.mkdir()
    paths = []
    for index in range(5):
        path = source / f"card{index}.jpg"
        Image.new("RGB", (50, 50), color="red").save(str(path))
        paths.append(str(path))

    # Force one path per prep chunk so the batching contract is visible
    # even with a tiny test fixture.
    monkeypatch.setattr(vireo_app, "DUPLICATE_CHECK_PREP_BATCH_SIZE", 1)

    resp = app.test_client().post(
        "/api/import/check-duplicates", json={"paths": paths}
    )
    events = parse_sse_events(resp.data)
    preparing = [
        event["preparing"] for event in events if "preparing" in event
    ]
    assert preparing == [1, 2, 3, 4, 5], (
        f"expected one prep heartbeat per batch reaching total; got "
        f"{preparing}"
    )
    # The prep events precede every per-file event — the checker only
    # walks paths after all of prep is done, and the per-file loop is
    # what emits ``checked``.
    order = [
        "preparing" if "preparing" in event
        else ("checked" if "checked" in event and not event.get("done")
              else "done" if event.get("done") else "other")
        for event in events
    ]
    last_prep = max(i for i, tag in enumerate(order) if tag == "preparing")
    first_checked = next(
        (i for i, tag in enumerate(order) if tag == "checked"), None
    )
    if first_checked is not None:
        assert last_prep < first_checked, (
            "prep heartbeats must precede per-file checked events"
        )


def test_check_duplicates_ignores_zero_byte_images(app_and_db, tmp_path):
    """Empty image placeholders should not be reported as duplicate photos."""
    app, db, fid = app_and_db
    from scanner import EMPTY_FILE_SHA256

    # Historical DB state: older scans could store the empty-file hash.
    photo_ingest.add_photo(
        db, folder_id=fid,
        filename="empty.NEF",
        extension=".nef",
        file_size=0,
        file_mtime=1.0,
        file_hash=EMPTY_FILE_SHA256,
    )

    source = tmp_path / "source"
    source.mkdir()
    (source / "DSC_0001.NEF").write_bytes(b"")
    (source / "DSC_0002.NEF").write_bytes(b"")

    client = app.test_client()
    resp = client.post("/api/import/check-duplicates", json={
        "paths": [str(source / "DSC_0001.NEF"), str(source / "DSC_0002.NEF")],
    })

    events = parse_sse_events(resp.data)
    done = [e for e in events if e.get("done")]
    assert len(done) == 1
    assert done[0]["duplicate_count"] == 0


def test_check_duplicates_missing_file_skipped(app_and_db, tmp_path):
    """Missing files are skipped without crashing."""
    app, db, fid = app_and_db

    source = tmp_path / "source"
    source.mkdir()
    Image.new("RGB", (50, 50), color="green").save(str(source / "real.jpg"))

    client = app.test_client()
    resp = client.post("/api/import/check-duplicates", json={
        "paths": [str(source / "real.jpg"), str(source / "gone.jpg")],
    })
    assert resp.status_code == 200

    events = parse_sse_events(resp.data)
    done = [e for e in events if e.get("done")]
    assert len(done) == 1
    assert done[0]["checked"] == 2  # Both counted as checked


def test_check_duplicates_zero_byte_file_does_not_swallow_pending_batch(
    app_and_db, tmp_path
):
    """A zero-byte path at end-of-list must
    not eat already-queued ``batch_duplicates``. The pipeline UI only
    learns about duplicates from emitted ``data.duplicates`` events; if
    the end-of-list yield is skipped, ``duplicate_count`` reports the
    duplicate but the UI never deselects it.
    """
    app, db, fid = app_and_db

    library_dir = tmp_path / "library"
    library_dir.mkdir(exist_ok=True)
    img = Image.new("RGB", (50, 50), color="red")
    img.save(str(library_dir / "existing.jpg"))

    from scanner import scan
    scan(str(library_dir), db)

    source = tmp_path / "source"
    source.mkdir()
    img.save(str(source / "duplicate.jpg"))  # Will match the library hash.
    (source / "empty.NEF").write_bytes(b"")

    client = app.test_client()
    # Order matters: empty file is LAST, so the only opportunity to emit
    # the queued duplicate is the ``checked == total`` branch.
    resp = client.post("/api/import/check-duplicates", json={
        "paths": [str(source / "duplicate.jpg"), str(source / "empty.NEF")],
    })

    events = parse_sse_events(resp.data)
    done = [e for e in events if e.get("done")]
    assert len(done) == 1
    assert done[0]["duplicate_count"] == 1

    all_duplicates = []
    for e in events:
        if "duplicates" in e:
            all_duplicates.extend(e["duplicates"])
    assert str(source / "duplicate.jpg") in all_duplicates, (
        "Zero-byte trailing path must not skip the final batch emit; "
        "the duplicate.jpg path needs to surface in a data.duplicates "
        "event so the import UI can deselect it."
    )


# --------------------------------------------------------------------------
# Destination recovery awareness. A cancelled/crashed run leaves files at
# the planned destination that are not yet cataloged; the import run adopts
# them via crash recovery (verify + catalog, no re-copy). The preview must
# say so instead of counting them "to copy" — a catalog-only check reads
# "5,523 to copy / 0 duplicates" while 9 files already sit on the NAS.
# --------------------------------------------------------------------------

def _make_dated_source(tmp_path, name="IMG_0100.jpg", color="red"):
    """A source file whose mtime (no EXIF) plans it into 2026/2026-07-03."""
    from datetime import datetime

    source = tmp_path / "source"
    source.mkdir(exist_ok=True)
    path = source / name
    Image.new("RGB", (50, 50), color=color).save(str(path))
    ts = datetime(2026, 7, 3, 10, 0, 0).timestamp()
    os.utime(str(path), (ts, ts))
    return path


def _recovered_paths(events):
    out = []
    for e in events:
        out.extend(e.get("recovered") or [])
    return out


@pytest.mark.parametrize("template", ["%Y/%Y-%m-%d", "{file_type}/%Y/%Y-%m-%d"])
def test_check_duplicates_reports_files_already_at_destination(
    app_and_db, tmp_path, template
):
    """Same name + same size at the planned destination folder → streamed
    as ``recovered``, not counted as duplicate or left in "to copy"."""
    app, db, fid = app_and_db

    src = _make_dated_source(tmp_path)
    dest = tmp_path / "archive"
    planned = dest / "2026" / "2026-07-03"
    if "{file_type}" in template:
        planned = dest / "JPEG" / "2026" / "2026-07-03"
    planned.mkdir(parents=True)
    import shutil
    shutil.copy2(str(src), str(planned / src.name))

    client = app.test_client()
    resp = client.post("/api/import/check-duplicates", json={
        "paths": [str(src)],
        "destination": str(dest),
        "folder_template": template,
    })
    assert resp.status_code == 200

    events = parse_sse_events(resp.data)
    done = [e for e in events if e.get("done")]
    assert len(done) == 1
    assert done[0]["duplicate_count"] == 0
    assert done[0]["recovered_count"] == 1
    assert str(src) in _recovered_paths(events)


def test_check_duplicates_recovery_requires_size_match(app_and_db, tmp_path):
    """A same-named file with different bytes at the destination is NOT a
    recovery candidate — the run would suffix-copy the source instead."""
    app, db, fid = app_and_db

    src = _make_dated_source(tmp_path)
    dest = tmp_path / "archive"
    planned = dest / "2026" / "2026-07-03"
    planned.mkdir(parents=True)
    (planned / src.name).write_bytes(b"different bytes entirely")

    client = app.test_client()
    resp = client.post("/api/import/check-duplicates", json={
        "paths": [str(src)],
        "destination": str(dest),
    })
    events = parse_sse_events(resp.data)
    done = [e for e in events if e.get("done")]
    assert done[0]["recovered_count"] == 0
    assert _recovered_paths(events) == []


def test_check_duplicates_catalog_duplicate_wins_over_recovery(
    app_and_db, tmp_path
):
    """A file that is both cataloged (library twin) and present at the
    planned destination counts as a duplicate — mirroring the run, whose
    duplicate gate runs before the crash-recovery adopt."""
    app, db, fid = app_and_db

    library_dir = tmp_path / "library"
    library_dir.mkdir(exist_ok=True)
    src = _make_dated_source(tmp_path)
    import shutil
    shutil.copy2(str(src), str(library_dir / src.name))
    from scanner import scan
    scan(str(library_dir), db)

    dest = tmp_path / "archive"
    planned = dest / "2026" / "2026-07-03"
    planned.mkdir(parents=True)
    shutil.copy2(str(src), str(planned / src.name))

    client = app.test_client()
    resp = client.post("/api/import/check-duplicates", json={
        "paths": [str(src)],
        "destination": str(dest),
    })
    events = parse_sse_events(resp.data)
    done = [e for e in events if e.get("done")]
    assert done[0]["duplicate_count"] == 1
    assert done[0]["recovered_count"] == 0
    assert _recovered_paths(events) == []


def test_check_duplicates_no_destination_reports_no_recovery(
    app_and_db, tmp_path
):
    """Without a destination in the request the endpoint behaves exactly
    as before — zero recovered, no errors."""
    app, db, fid = app_and_db

    src = _make_dated_source(tmp_path)
    client = app.test_client()
    resp = client.post("/api/import/check-duplicates", json={
        "paths": [str(src)],
    })
    assert resp.status_code == 200
    events = parse_sse_events(resp.data)
    done = [e for e in events if e.get("done")]
    assert done[0].get("recovered_count", 0) == 0
    assert _recovered_paths(events) == []


def test_check_duplicates_zero_byte_source_is_recovered(
    app_and_db, tmp_path
):
    """A zero-byte source with an empty file already at the planned
    destination name IS a recovery — the preview must say so.

    This flipped in PR 7b. The endpoint used to return False for every
    zero-byte source, reasoning that "the checker gives them no identity
    either" — but that conflates duplicate identity with crash-recovery
    adoption. The import job adopts an empty candidate for an empty
    source (at the primary name on the local path since long before PR
    7b, and at every candidate position on both transports since flip
    A), so the old answer left the preview counting a file as a transfer
    the run would never perform.
    """
    from datetime import datetime

    app, db, fid = app_and_db

    source = tmp_path / "source"
    source.mkdir(exist_ok=True)
    src = source / "DSC_0001.NEF"
    src.write_bytes(b"")
    ts = datetime(2026, 7, 3, 10, 0, 0).timestamp()
    os.utime(str(src), (ts, ts))

    dest = tmp_path / "archive"
    planned = dest / "2026" / "2026-07-03"
    planned.mkdir(parents=True)
    (planned / "DSC_0001.NEF").write_bytes(b"")

    client = app.test_client()
    resp = client.post("/api/import/check-duplicates", json={
        "paths": [str(src)],
        "destination": str(dest),
    })
    events = parse_sse_events(resp.data)
    done = [e for e in events if e.get("done")]
    assert done[0]["recovered_count"] == 1
    assert str(src) in _recovered_paths(events)


def test_check_duplicates_zero_byte_source_recovered_at_suffix_slot(
    app_and_db, tmp_path
):
    """Same rule one slot along: a non-empty file holds the primary name
    and this source's empty twin sits at the first suffix. Mirrors
    ``test_local_zero_byte_suffix_candidate_adopts_with_checker`` in the
    import-job suite (PR 7b flip A)."""
    from datetime import datetime

    app, db, fid = app_and_db

    source = tmp_path / "source"
    source.mkdir(exist_ok=True)
    src = source / "DSC_0001.NEF"
    src.write_bytes(b"")
    ts = datetime(2026, 7, 3, 10, 0, 0).timestamp()
    os.utime(str(src), (ts, ts))

    dest = tmp_path / "archive"
    planned = dest / "2026" / "2026-07-03"
    planned.mkdir(parents=True)
    (planned / "DSC_0001.NEF").write_bytes(b"not empty")
    (planned / "DSC_0001_1.NEF").write_bytes(b"")

    client = app.test_client()
    resp = client.post("/api/import/check-duplicates", json={
        "paths": [str(src)],
        "destination": str(dest),
    })
    events = parse_sse_events(resp.data)
    done = [e for e in events if e.get("done")]
    assert done[0]["recovered_count"] == 1
    assert str(src) in _recovered_paths(events)


@pytest.mark.skipif(
    sys.platform == "win32",
    reason="os.mkfifo is POSIX-only.",
)
def test_check_duplicates_zero_byte_source_not_recovered_from_fifo(
    app_and_db, tmp_path
):
    """A FIFO at the planned name is not a recovery, matching the import
    job's S_ISREG guard: it stats as size 0, so without the regular-file
    rule both sides would treat it as this empty source's archive copy.
    The preview retains the occupied name but records no regular-file
    metadata for it, so the shared adoption policy cannot accept it."""
    from datetime import datetime

    app, db, fid = app_and_db

    source = tmp_path / "source"
    source.mkdir(exist_ok=True)
    src = source / "DSC_0001.NEF"
    src.write_bytes(b"")
    ts = datetime(2026, 7, 3, 10, 0, 0).timestamp()
    os.utime(str(src), (ts, ts))

    dest = tmp_path / "archive"
    planned = dest / "2026" / "2026-07-03"
    planned.mkdir(parents=True)
    os.mkfifo(str(planned / "DSC_0001.NEF"))

    client = app.test_client()
    resp = client.post("/api/import/check-duplicates", json={
        "paths": [str(src)],
        "destination": str(dest),
    })
    events = parse_sse_events(resp.data)
    done = [e for e in events if e.get("done")]
    assert done[0]["recovered_count"] == 0
    assert _recovered_paths(events) == []


@pytest.mark.skipif(
    sys.platform == "win32",
    reason="os.symlink usually requires elevation on Windows.",
)
@pytest.mark.parametrize("with_source_roots", [False, True])
def test_check_duplicates_recovery_follows_offcard_symlinks_only_with_source_roots(
    app_and_db, tmp_path, with_source_roots,
):
    """Follow safe links with complete roots; legacy clients under-report."""
    from datetime import datetime

    app, db, fid = app_and_db

    source = tmp_path / "source"
    source.mkdir(exist_ok=True)
    src = source / "DSC_0001.NEF"
    src.write_bytes(b"the real bytes")
    ts = datetime(2026, 7, 3, 10, 0, 0).timestamp()
    os.utime(str(src), (ts, ts))

    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()
    real_target = elsewhere / "landed.NEF"
    real_target.write_bytes(b"the real bytes")

    dest = tmp_path / "archive"
    planned = dest / "2026" / "2026-07-03"
    planned.mkdir(parents=True)
    os.symlink(str(real_target), str(planned / "DSC_0001.NEF"))

    client = app.test_client()
    resp = client.post("/api/import/check-duplicates", json={
        "paths": [str(src)],
        "destination": str(dest),
        **({"sources": [str(source)]} if with_source_roots else {}),
    })
    events = parse_sse_events(resp.data)
    done = [e for e in events if e.get("done")]
    assert done[0]["recovered_count"] == int(with_source_roots)
    assert _recovered_paths(events) == ([str(src)] if with_source_roots else [])


@pytest.mark.skipif(
    sys.platform == "win32",
    reason="os.symlink usually requires elevation on Windows.",
)
def test_check_duplicates_never_reports_recovery_via_a_card_symlink(
    app_and_db, tmp_path,
):
    """A different file on the same card cannot prove off-card recovery."""
    from datetime import datetime

    app, db, fid = app_and_db

    card = tmp_path / "card"
    card.mkdir(exist_ok=True)
    src = card / "DSC_0001.NEF"
    src.write_bytes(b"the real bytes")
    # A DIFFERENT card file with identical bytes — samefile against the
    # current source is False, so only a source-root check catches it.
    sibling = card / "DSC_0002.NEF"
    sibling.write_bytes(b"the real bytes")
    ts = datetime(2026, 7, 3, 10, 0, 0).timestamp()
    for p in (src, sibling):
        os.utime(str(p), (ts, ts))

    dest = tmp_path / "archive"
    planned = dest / "2026" / "2026-07-03"
    planned.mkdir(parents=True)
    os.symlink(str(sibling), str(planned / "DSC_0001.NEF"))

    client = app.test_client()
    resp = client.post("/api/import/check-duplicates", json={
        "paths": [str(src)],
        "destination": str(dest),
        "sources": [str(card)],
    })
    events = parse_sse_events(resp.data)
    done = [e for e in events if e.get("done")]
    assert done[0]["recovered_count"] == 0, (
        "reported recovery for bytes that exist only on the card"
    )
    assert _recovered_paths(events) == []


@pytest.mark.skipif(
    sys.platform == "win32",
    reason="os.symlink usually requires elevation on Windows.",
)
@pytest.mark.parametrize("with_source_roots", [False, True])
def test_check_duplicates_recovery_stops_at_unverifiable_primary_symlink(
    app_and_db, tmp_path, with_source_roots,
):
    """A primary that symlinks to another card file poisons the walk.

    A legacy client (no ``sources``) cannot verify where the primary link
    points, so advancing past it to a byte-identical ``name_1.ext`` would
    report "recovered" for a file the real importer rejects via its
    source-root guard. Both the omitted-roots case and the complete-roots
    case must therefore drop the file from the recovery stream.
    """
    from datetime import datetime

    app, db, fid = app_and_db

    card = tmp_path / "card"
    card.mkdir(exist_ok=True)
    src = card / "IMG.jpg"
    src.write_bytes(b"the real bytes")
    other = card / "other.jpg"
    other.write_bytes(b"different bytes on the card")  # different inode + bytes
    ts = datetime(2026, 7, 3, 10, 0, 0).timestamp()
    for p in (src, other):
        os.utime(str(p), (ts, ts))

    dest = tmp_path / "archive"
    planned = dest / "2026" / "2026-07-03"
    planned.mkdir(parents=True)
    # Primary name links to a different card file (not the source).
    os.symlink(str(other), str(planned / "IMG.jpg"))
    # A later matching regular file sits at the suffix slot the walk
    # would advance to; without the primary-symlink stop, legacy clients
    # would misreport this as recovery.
    (planned / "IMG_1.jpg").write_bytes(b"the real bytes")

    client = app.test_client()
    resp = client.post("/api/import/check-duplicates", json={
        "paths": [str(src)],
        "destination": str(dest),
        **({"sources": [str(card)]} if with_source_roots else {}),
    })
    events = parse_sse_events(resp.data)
    done = [e for e in events if e.get("done")]
    assert done[0]["recovered_count"] == 0, (
        "advanced past an unverifiable primary symlink to a card-matching suffix"
    )
    assert _recovered_paths(events) == []


def test_check_duplicates_rejects_relative_destination(app_and_db, tmp_path):
    app, db, fid = app_and_db
    src = _make_dated_source(tmp_path)
    client = app.test_client()
    resp = client.post("/api/import/check-duplicates", json={
        "paths": [str(src)],
        "destination": "relative/archive",
    })
    assert resp.status_code == 400


def test_check_duplicates_rejects_unsafe_template(app_and_db, tmp_path):
    app, db, fid = app_and_db
    src = _make_dated_source(tmp_path)
    client = app.test_client()
    resp = client.post("/api/import/check-duplicates", json={
        "paths": [str(src)],
        "destination": str(tmp_path / "archive"),
        "folder_template": "../escape",
    })
    assert resp.status_code == 400


def test_check_duplicates_recovery_walks_suffix_slots(app_and_db, tmp_path):
    """When the primary name is taken by a different file (crash left a
    colliding placeholder), the run walks ``name_1.ext``/``name_2.ext``
    and adopts the first byte-identical suffix. Preview must mirror that
    walk with size-as-proxy — otherwise a collision-retry reports files
    as "to copy" even though Start hashes and adopts them without
    transfer."""
    app, db, fid = app_and_db

    src = _make_dated_source(tmp_path)
    dest = tmp_path / "archive"
    planned = dest / "2026" / "2026-07-03"
    planned.mkdir(parents=True)

    # Primary slot is occupied by a same-named but different-sized file
    # (e.g. an unrelated existing archive photo). The interrupted run's
    # previous copy of THIS source landed at IMG_0100_1.jpg — same size
    # as source, byte-identical (size is the preview's stand-in for that).
    (planned / src.name).write_bytes(b"different sized existing photo")
    import shutil
    shutil.copy2(str(src), str(planned / "IMG_0100_1.jpg"))

    client = app.test_client()
    resp = client.post("/api/import/check-duplicates", json={
        "paths": [str(src)],
        "destination": str(dest),
        "folder_template": "%Y/%Y-%m-%d",
    })
    events = parse_sse_events(resp.data)
    done = [e for e in events if e.get("done")]
    assert len(done) == 1
    assert done[0]["recovered_count"] == 1
    assert str(src) in _recovered_paths(events)


def test_check_duplicates_recovery_stops_at_first_free_suffix(
    app_and_db, tmp_path
):
    """Primary taken by a different-sized file, and every existing suffix
    slot also differs in size — the run would copy the source to the
    first free slot (e.g. ``IMG_0100_2.jpg``), so the preview must NOT
    call this a recovery."""
    app, db, fid = app_and_db

    src = _make_dated_source(tmp_path)
    dest = tmp_path / "archive"
    planned = dest / "2026" / "2026-07-03"
    planned.mkdir(parents=True)

    (planned / src.name).write_bytes(b"different-sized primary")
    # IMG_0100_1.jpg exists but is a different size — the run would hash-
    # skip it and advance to IMG_0100_2.jpg (a free slot), meaning a real
    # copy happens.
    (planned / "IMG_0100_1.jpg").write_bytes(
        b"another different-sized colliding file"
    )

    client = app.test_client()
    resp = client.post("/api/import/check-duplicates", json={
        "paths": [str(src)],
        "destination": str(dest),
        "folder_template": "%Y/%Y-%m-%d",
    })
    events = parse_sse_events(resp.data)
    done = [e for e in events if e.get("done")]
    assert done[0]["recovered_count"] == 0
    assert _recovered_paths(events) == []


def test_check_duplicates_recovery_skips_size_mismatched_suffixes(
    app_and_db, tmp_path
):
    """The walk must advance past size-mismatched suffix slots — mirroring
    the run's hash-mismatch skip — before adopting a further slot that
    does size-match. A one-slot-only check would miss the adoption."""
    app, db, fid = app_and_db

    src = _make_dated_source(tmp_path)
    dest = tmp_path / "archive"
    planned = dest / "2026" / "2026-07-03"
    planned.mkdir(parents=True)

    (planned / src.name).write_bytes(b"different-sized primary")
    (planned / "IMG_0100_1.jpg").write_bytes(b"another different-sized file")
    import shutil
    # IMG_0100_2.jpg is the adopted-from-crash copy of this source.
    shutil.copy2(str(src), str(planned / "IMG_0100_2.jpg"))

    client = app.test_client()
    resp = client.post("/api/import/check-duplicates", json={
        "paths": [str(src)],
        "destination": str(dest),
        "folder_template": "%Y/%Y-%m-%d",
    })
    events = parse_sse_events(resp.data)
    done = [e for e in events if e.get("done")]
    assert done[0]["recovered_count"] == 1
    assert str(src) in _recovered_paths(events)


def test_check_duplicates_recovery_rejects_same_size_different_bytes(
    app_and_db, tmp_path
):
    """A destination file with the same name and byte size but different
    contents (e.g. a corrupt partial file, or an unrelated coincidence)
    must NOT be reported as recovered. The import path hashes the
    candidate and suffix-copies on a mismatch, so the preview would
    otherwise subtract the file from ``to copy`` and promise "not
    re-copied" for a file the run will re-copy under a numbered suffix.
    """
    app, db, fid = app_and_db

    src = _make_dated_source(tmp_path)
    dest = tmp_path / "archive"
    planned = dest / "2026" / "2026-07-03"
    planned.mkdir(parents=True)

    # Land a same-name same-size but different-content file at the
    # primary slot. Padded to exactly match the source size.
    src_size = os.path.getsize(str(src))
    (planned / src.name).write_bytes(b"X" * src_size)

    client = app.test_client()
    resp = client.post("/api/import/check-duplicates", json={
        "paths": [str(src)],
        "destination": str(dest),
        "folder_template": "%Y/%Y-%m-%d",
    })
    events = parse_sse_events(resp.data)
    done = [e for e in events if e.get("done")]
    assert len(done) == 1
    assert done[0]["recovered_count"] == 0
    assert _recovered_paths(events) == []


def test_check_duplicates_recovery_walks_past_same_size_mismatch_to_adopt(
    app_and_db, tmp_path
):
    """Primary slot has same size but different bytes → the run advances
    the walk (via hash mismatch) and adopts a further byte-identical
    suffix. The preview must mirror that walk: advance past same-size-
    different-bytes slots, adopt the first byte-identical candidate.
    """
    app, db, fid = app_and_db

    src = _make_dated_source(tmp_path)
    dest = tmp_path / "archive"
    planned = dest / "2026" / "2026-07-03"
    planned.mkdir(parents=True)

    # Primary slot: same size, different bytes (must not be adopted).
    src_size = os.path.getsize(str(src))
    (planned / src.name).write_bytes(b"Y" * src_size)
    # IMG_0100_1.jpg: byte-identical to source (the run's actual adopt).
    import shutil
    shutil.copy2(str(src), str(planned / "IMG_0100_1.jpg"))

    client = app.test_client()
    resp = client.post("/api/import/check-duplicates", json={
        "paths": [str(src)],
        "destination": str(dest),
        "folder_template": "%Y/%Y-%m-%d",
    })
    events = parse_sse_events(resp.data)
    done = [e for e in events if e.get("done")]
    assert done[0]["recovered_count"] == 1
    assert str(src) in _recovered_paths(events)


def test_check_duplicates_recovery_skips_hashing_when_no_collision(
    app_and_db, tmp_path, monkeypatch
):
    """No size collision at the destination → the preview must not hash
    the source. Fresh imports (the common case) stay cheap; hashing is
    scoped to actual collision candidates."""
    app, db, fid = app_and_db

    src = _make_dated_source(tmp_path)
    dest = tmp_path / "archive"
    # Planned folder is empty — no candidate at the primary slot at all.
    (dest / "2026" / "2026-07-03").mkdir(parents=True)

    import scanner
    hash_calls = []
    real_hash = scanner.compute_file_hash

    def _counting_hash(path, *a, **kw):
        hash_calls.append(path)
        return real_hash(path, *a, **kw)

    monkeypatch.setattr(scanner, "compute_file_hash", _counting_hash)
    monkeypatch.setattr(scanner.hashing, "compute_file_hash", _counting_hash)

    client = app.test_client()
    resp = client.post("/api/import/check-duplicates", json={
        "paths": [str(src)],
        "destination": str(dest),
        "folder_template": "%Y/%Y-%m-%d",
    })
    events = parse_sse_events(resp.data)
    done = [e for e in events if e.get("done")]
    assert done[0]["recovered_count"] == 0
    assert hash_calls == [], (
        f"expected no content hashing without a size collision, got "
        f"{len(hash_calls)} hash call(s): {hash_calls}"
    )


def test_check_duplicates_recovery_batches_exif_reads_in_verify_mode(
    app_and_db, tmp_path, monkeypatch
):
    """verify_by_hash makes checker.prepare() a no-op, so the recovery
    check must batch its own capture-time resolution — one call for the
    whole request, not one lazy ExifTool spawn per file."""
    app, db, fid = app_and_db

    srcs = [
        _make_dated_source(tmp_path, name=f"IMG_010{i}.jpg", color=c)
        for i, c in enumerate(["red", "green", "blue"])
    ]
    dest = tmp_path / "archive"
    planned = dest / "2026" / "2026-07-03"
    planned.mkdir(parents=True)
    import shutil
    shutil.copy2(str(srcs[0]), str(planned / srcs[0].name))

    import import_dedup
    real = import_dedup.source_capture_timestamps
    calls = []

    def _counting(files, *a, **kw):
        calls.append(list(files))
        return real(files, *a, **kw)

    monkeypatch.setattr(
        import_dedup, "source_capture_timestamps", _counting)

    client = app.test_client()
    resp = client.post("/api/import/check-duplicates", json={
        "paths": [str(s) for s in srcs],
        "verify_by_hash": True,
        "destination": str(dest),
    })
    events = parse_sse_events(resp.data)
    done = [e for e in events if e.get("done")]
    assert done[0]["recovered_count"] == 1
    assert str(srcs[0]) in _recovered_paths(events)
    assert len(calls) == 1, (
        f"expected one batched capture-time resolution, got {len(calls)}: "
        f"{[len(c) for c in calls]}"
    )


# --------------------------------------------------------------------------
# skip_duplicates=False mirrors the import job's dedup-off mode:
# library-dedup checker isn't consulted, but crash-recovery adoption of
# byte-identical files at the destination still fires. The retry preview
# after a cancelled dedup-off run has to reflect that, or "to copy" would
# double-count the files a resumed run will adopt without transferring.
# --------------------------------------------------------------------------

def test_check_duplicates_skip_false_suppresses_duplicate_verdicts(
    app_and_db, tmp_path
):
    """With ``skip_duplicates: false`` no cataloged file is reported as a
    duplicate — matching the import run's dedup-off mode, which doesn't
    consult the library checker at all."""
    app, db, fid = app_and_db

    library_dir = tmp_path / "library"
    library_dir.mkdir(exist_ok=True)
    src = _make_dated_source(tmp_path)
    import shutil
    shutil.copy2(str(src), str(library_dir / src.name))
    from scanner import scan
    scan(str(library_dir), db)

    client = app.test_client()
    resp = client.post("/api/import/check-duplicates", json={
        "paths": [str(src)],
        "skip_duplicates": False,
    })
    assert resp.status_code == 200
    events = parse_sse_events(resp.data)
    done = [e for e in events if e.get("done")]
    assert len(done) == 1
    assert done[0]["duplicate_count"] == 0
    # No ``duplicates`` batches at all — nothing to subtract from "to copy".
    for e in events:
        assert not e.get("duplicates")


def test_check_duplicates_skip_false_still_reports_recovery(
    app_and_db, tmp_path
):
    """With ``skip_duplicates: false`` the recovery gate still fires:
    a byte-identical file at the planned destination is streamed as
    ``recovered`` so the dedup-off retry preview subtracts it from the
    transfer count, matching the run's unconditional crash-recovery."""
    app, db, fid = app_and_db

    src = _make_dated_source(tmp_path)
    dest = tmp_path / "archive"
    planned = dest / "2026" / "2026-07-03"
    planned.mkdir(parents=True)
    import shutil
    shutil.copy2(str(src), str(planned / src.name))

    client = app.test_client()
    resp = client.post("/api/import/check-duplicates", json={
        "paths": [str(src)],
        "skip_duplicates": False,
        "destination": str(dest),
        "folder_template": "%Y/%Y-%m-%d",
    })
    events = parse_sse_events(resp.data)
    done = [e for e in events if e.get("done")]
    assert done[0]["duplicate_count"] == 0
    assert done[0]["recovered_count"] == 1
    assert str(src) in _recovered_paths(events)


def test_check_duplicates_skip_false_reports_cataloged_twin_as_recovered(
    app_and_db, tmp_path
):
    """A file that is BOTH a library twin AND already at the destination:
    with ``skip_duplicates: false`` it must be streamed as ``recovered``
    (matching what the dedup-off run does — it doesn't consult the
    checker, then crash-recovery adopts the on-disk copy). Without this
    the preview would emit no verdict for it and it would stay counted in
    "to copy", overstating the transfer after a cancelled dedup-off run
    of a batch that happened to contain a library duplicate."""
    app, db, fid = app_and_db

    library_dir = tmp_path / "library"
    library_dir.mkdir(exist_ok=True)
    src = _make_dated_source(tmp_path)
    import shutil
    shutil.copy2(str(src), str(library_dir / src.name))
    from scanner import scan
    scan(str(library_dir), db)

    dest = tmp_path / "archive"
    planned = dest / "2026" / "2026-07-03"
    planned.mkdir(parents=True)
    shutil.copy2(str(src), str(planned / src.name))

    client = app.test_client()
    resp = client.post("/api/import/check-duplicates", json={
        "paths": [str(src)],
        "skip_duplicates": False,
        "destination": str(dest),
    })
    events = parse_sse_events(resp.data)
    done = [e for e in events if e.get("done")]
    assert done[0]["duplicate_count"] == 0
    assert done[0]["recovered_count"] == 1
    assert str(src) in _recovered_paths(events)


def test_check_duplicates_skip_true_by_default_preserves_contract(
    app_and_db, tmp_path
):
    """Omitting ``skip_duplicates`` defaults to True — the pre-existing
    endpoint contract. A cataloged twin at the destination stays reported
    as a duplicate (duplicate gate wins over recovery), just like before
    the flag was introduced."""
    app, db, fid = app_and_db

    library_dir = tmp_path / "library"
    library_dir.mkdir(exist_ok=True)
    src = _make_dated_source(tmp_path)
    import shutil
    shutil.copy2(str(src), str(library_dir / src.name))
    from scanner import scan
    scan(str(library_dir), db)

    dest = tmp_path / "archive"
    planned = dest / "2026" / "2026-07-03"
    planned.mkdir(parents=True)
    shutil.copy2(str(src), str(planned / src.name))

    client = app.test_client()
    resp = client.post("/api/import/check-duplicates", json={
        "paths": [str(src)],
        "destination": str(dest),
    })
    events = parse_sse_events(resp.data)
    done = [e for e in events if e.get("done")]
    assert done[0]["duplicate_count"] == 1
    assert done[0]["recovered_count"] == 0


def test_check_duplicates_recovery_skipped_when_candidate_is_source(
    app_and_db, tmp_path
):
    """The destination-folder template renders the planned destination
    back onto the source folder (e.g. importing
    /archive/2026/2026-07-03/IMG.jpg with destination /archive and
    template %Y/%Y-%m-%d), so the primary candidate IS the source file
    itself. The run rejects that self-copy overlap and fails the file;
    the preview must NOT promise "verified & adopted, not re-copied"
    and subtract it from "to copy". Mirrors import_job's samefile guard.
    """
    from datetime import datetime

    # Source lives INSIDE what will become the planned destination
    # folder — archive/2026/2026-07-03 renders back onto itself.
    archive = tmp_path / "archive"
    src_folder = archive / "2026" / "2026-07-03"
    src_folder.mkdir(parents=True)
    src = src_folder / "IMG_0100.jpg"
    Image.new("RGB", (50, 50), color="red").save(str(src))
    ts = datetime(2026, 7, 3, 10, 0, 0).timestamp()
    os.utime(str(src), (ts, ts))

    app, db, fid = app_and_db
    client = app.test_client()
    resp = client.post("/api/import/check-duplicates", json={
        "paths": [str(src)],
        "destination": str(archive),
        "folder_template": "%Y/%Y-%m-%d",
    })
    assert resp.status_code == 200
    events = parse_sse_events(resp.data)
    done = [e for e in events if e.get("done")]
    assert done[0]["recovered_count"] == 0
    assert _recovered_paths(events) == []


def test_check_duplicates_recovery_skipped_for_source_via_symlink(
    app_and_db, tmp_path
):
    """Source path and planned-destination candidate resolve to the
    same inode via a symlinked source directory. os.path.samefile
    catches it even when the literal paths differ, matching
    import_job's guard: the run fails the file, so the preview must
    report not-recovered."""
    from datetime import datetime

    archive = tmp_path / "archive"
    real_folder = archive / "2026" / "2026-07-03"
    real_folder.mkdir(parents=True)
    real_src = real_folder / "IMG_0200.jpg"
    Image.new("RGB", (50, 50), color="blue").save(str(real_src))
    ts = datetime(2026, 7, 3, 10, 0, 0).timestamp()
    os.utime(str(real_src), (ts, ts))

    # A symlink to the real source folder. Passing the file via the
    # symlink path makes the literal source string differ from the
    # planned destination path, but both stat to the same inode.
    link_folder = tmp_path / "card_link"
    if not hasattr(os, "symlink"):
        pytest.skip("symlinks unavailable")
    try:
        os.symlink(str(real_folder), str(link_folder))
    except (OSError, NotImplementedError):
        pytest.skip("symlink creation not permitted")
    src_via_link = link_folder / "IMG_0200.jpg"

    app, db, fid = app_and_db
    client = app.test_client()
    resp = client.post("/api/import/check-duplicates", json={
        "paths": [str(src_via_link)],
        "destination": str(archive),
        "folder_template": "%Y/%Y-%m-%d",
    })
    assert resp.status_code == 200
    events = parse_sse_events(resp.data)
    done = [e for e in events if e.get("done")]
    assert done[0]["recovered_count"] == 0
    assert _recovered_paths(events) == []


def _pair_unrecovered_companions(db, fid, library, count):
    """RAW rows whose JPEG companions have no stored identity yet."""
    jpegs = []
    for i in range(count):
        jpeg = library / f"PAIR_{i}.jpg"
        Image.new("RGB", (40, 40), color=(i * 40, 0, 0)).save(str(jpeg))
        pid = photo_ingest.add_photo(
            db, folder_id=fid, filename=f"PAIR_{i}.nef", extension=".nef",
            file_size=10, file_mtime=1,
        )
        db.conn.execute(
            "UPDATE photos SET companion_path=? WHERE id=?", (jpeg.name, pid))
        jpegs.append(jpeg)
    db.conn.commit()
    return jpegs


def test_catalog_companion_recovery_streams_before_the_duplicate_check(
        app_and_db, tmp_path, monkeypatch):
    import import_dedup

    monkeypatch.setattr(import_dedup, "COMPANION_RECOVERY_BATCH_SIZE", 1)
    app, db, fid = app_and_db
    library = tmp_path / "library"
    library.mkdir(exist_ok=True)
    jpegs = _pair_unrecovered_companions(db, fid, library, 2)
    card = tmp_path / "card"
    card.mkdir()
    on_card = card / jpegs[0].name
    on_card.write_bytes(jpegs[0].read_bytes())

    resp = app.test_client().post(
        "/api/import/check-duplicates",
        json={"paths": [str(on_card)], "verify_by_hash": True},
    )
    events = parse_sse_events(resp.data)

    assert [e["catalog_recovery"] for e in events[:2]] == [
        {"checked": 1, "total": 2}, {"checked": 2, "total": 2},
    ]
    assert not any("catalog_recovery" in e for e in events[2:])
    assert events[-1]["done"] is True
    assert events[-1]["duplicate_count"] == 1


def test_closed_duplicate_check_stops_companion_recovery(
        app_and_db, tmp_path, monkeypatch):
    """A superseded preview must stop reading the catalog's files once its
    client goes away, keeping the batches it finished."""
    import import_dedup

    monkeypatch.setattr(import_dedup, "COMPANION_RECOVERY_BATCH_SIZE", 1)
    app, db, fid = app_and_db
    library = tmp_path / "library"
    library.mkdir(exist_ok=True)
    _pair_unrecovered_companions(db, fid, library, 3)
    hashed = []
    real_hash = import_dedup.compute_file_hash
    monkeypatch.setattr(
        import_dedup, "compute_file_hash",
        lambda path: hashed.append(path) or real_hash(path),
    )
    source = tmp_path / "card.jpg"
    source.write_bytes(b"card")

    resp = app.test_client().post(
        "/api/import/check-duplicates",
        json={"paths": [str(source)]},
        buffered=False,
    )
    body = iter(resp.response)
    first = next(body)
    resp.close()

    assert b"catalog_recovery" in first
    assert len(hashed) == 1
    assert db.conn.execute(
        "SELECT COUNT(*) FROM companion_identities").fetchone()[0] == 1


@pytest.mark.parametrize("sources", [[], "not-a-list", ["relative/card"], [None], [1]])
def test_check_duplicates_rejects_invalid_source_roots(app_and_db, tmp_path, sources):
    app, _, _ = app_and_db
    source = _make_dated_source(tmp_path)
    response = app.test_client().post("/api/import/check-duplicates", json={
        "paths": [str(source)], "sources": sources,
        "destination": str(tmp_path / "archive"),
    })
    assert response.status_code == 400
    assert "sources" in response.json["error"]


_REMOTE_RECOVERY = {
    "offcard_link": "copied",
    "offcard_suffix_link": "copied",
    "other_source_primary_link": "recovered",
}
"""Remote outcomes that differ from a local destination's."""


@pytest.mark.parametrize("remote", [False, True])
@pytest.mark.parametrize("geometry,expected", [
    ("match", "recovered"),
    ("different_bytes", "copied"),
    ("free_before_match", "copied"),
    ("directory_before_match", "recovered"),
    ("unreadable_before_match", "recovered"),
    ("dangling_before_match", "recovered"),
    ("fifo_before_match", "recovered"),
    ("offcard_link", "recovered"),
    ("offcard_suffix_link", "recovered"),
    ("other_source_suffix_link", "recovered"),
    ("other_source_suffix_link_without_archive", "copied"),
    ("other_source_primary_link", "failed"),
])
def test_preview_and_import_recovery_agree(
        app_and_db, tmp_path, monkeypatch, remote, geometry, expected):
    """Exercise HTTP preview and both real import walks against the same files."""
    from import_job import ImportParams
    from test_import_job import (
        _install_fake_remote_rsync,
        _remote_archive_for,
        _remote_calls,
        _run_import,
    )

    if ("link" in geometry or "dangling" in geometry) and sys.platform == "win32":
        pytest.skip("symlink creation usually requires elevation on Windows")
    if geometry == "fifo_before_match" and not hasattr(os, "mkfifo"):
        pytest.skip("FIFO creation unavailable")
    app, _, _ = app_and_db
    source = _make_dated_source(tmp_path)
    other_card = tmp_path / "other-card"
    other_card.mkdir()
    other_source = other_card / "unselected.bin"
    other_source.write_bytes(source.read_bytes())
    roots = [str(source.parent), str(other_card)]
    archive = tmp_path / "archive"
    remote_target = None
    if remote:
        remote_target = _remote_archive_for(tmp_path)
        archive = tmp_path / "mount"
        _install_fake_remote_rsync(monkeypatch, _remote_calls(remote_target))
        monkeypatch.setattr("config.get_remote_target", lambda _id: remote_target["target"])
        # The preview resolves ssh from Settings → Paths / discovery, never
        # from the stored target, so point discovery at the fake NAS ssh.
        monkeypatch.setenv("VIREO_SSH_BIN", remote_target["target"]["ssh_bin"])
        # A NAS symlink is occupied but never adopted, and a NAS path is
        # compared with the sources as spelled.
        expected = _REMOTE_RECOVERY.get(geometry, expected)
    folder = archive / "2026" / "2026-07-03"
    folder.mkdir(parents=True)
    primary = folder / source.name
    suffix = folder / f"{source.stem}_1{source.suffix}"
    if geometry == "match":
        primary.write_bytes(source.read_bytes())
    elif geometry in (
        "different_bytes", "free_before_match", "other_source_suffix_link",
        "other_source_suffix_link_without_archive",
    ):
        primary.write_bytes(b"different content")
        if geometry == "free_before_match":
            (folder / f"{source.stem}_2{source.suffix}").write_bytes(source.read_bytes())
        elif geometry.startswith("other_source_suffix_link"):
            suffix.symlink_to(other_source)
            if geometry == "other_source_suffix_link":
                (folder / f"{source.stem}_2{source.suffix}").write_bytes(source.read_bytes())
    elif geometry in ("directory_before_match", "unreadable_before_match"):
        if geometry == "directory_before_match":
            primary.mkdir()
        else:
            primary.write_bytes(source.read_bytes())
            real_stat = os.stat

            def fail_primary_stat(path, *args, **kwargs):
                if str(path) == str(primary):
                    raise PermissionError("unreadable candidate")
                return real_stat(path, *args, **kwargs)

            monkeypatch.setattr(os, "stat", fail_primary_stat)
        suffix.write_bytes(source.read_bytes())
    elif geometry == "dangling_before_match":
        primary.symlink_to(tmp_path / "missing")
        suffix.write_bytes(source.read_bytes())
    elif geometry == "fifo_before_match":
        os.mkfifo(primary)
        suffix.write_bytes(source.read_bytes())
    elif geometry == "other_source_primary_link":
        primary.symlink_to(other_source)
        suffix.write_bytes(source.read_bytes())
    else:
        target = tmp_path / "offcard.jpg"
        target.write_bytes(source.read_bytes())
        if geometry == "offcard_suffix_link":
            primary.mkdir()
            suffix.symlink_to(target)
        else:
            primary.symlink_to(target)
    response = app.test_client().post("/api/import/check-duplicates", json={
        "paths": [str(source)], "sources": roots, "destination": str(archive),
        "skip_duplicates": False, **({"remote_target_id": "nas1"} if remote else {}),
    })
    assert response.status_code == 200
    events = parse_sse_events(response.data)
    assert events[-1]["recovered_count"] == int(expected == "recovered")
    _, _, result = _run_import(tmp_path, ImportParams(
        sources=roots, destination=str(archive), skip_duplicates=False,
        remote_target=remote_target, verify_by_hash=True,
    ))
    assert result["skipped_duplicate"] == int(expected == "recovered"), result
    assert result["copied"] == int(expected == "copied"), result
    assert result["failed"] == int(expected == "failed"), result
    assert source.is_file() and other_source.is_file()


@pytest.mark.parametrize("phase", ["listing", "suffixes"])
@pytest.mark.parametrize("alternate_spelling", [False, True])
def test_closed_recovery_preview_stops_long_walks(
        app_and_db, tmp_path, monkeypatch, phase, alternate_spelling):
    from web import imports

    app, _, _ = app_and_db
    source = _make_dated_source(tmp_path)
    folder = tmp_path / "archive" / "2026" / "2026-07-03"
    folder.mkdir(parents=True)
    # Non-regular entries used to disappear from the listing. Walking them
    # must yield so a disconnected request doesn't keep probing suffixes.
    for slot in range(4):
        name = source.name if slot == 0 else f"{source.stem}_{slot}{source.suffix}"
        (folder / name).mkdir()
    (folder / f"{source.stem}_4{source.suffix}").write_bytes(source.read_bytes())
    checkpoints = []

    def checkpoint(stream):
        # Planner paths may use forward slashes on Windows or contain '.'.
        in_listing = folder not in map(Path, stream.dir_listings)
        checkpoints.append("listing" if in_listing else "suffixes")
        if checkpoints[-1] == phase:
            # Emit only in the target phase. Delegating to the real checkpoint
            # in the other phase would race the 0.1s interval — the init-time
            # last_recovery_flush can elapse during catalog indexing on a
            # loaded run, firing a listing frame that closes the response
            # before any suffix checkpoint runs.
            yield ": checking recovery candidates\n\n"

    monkeypatch.setattr(imports._DuplicateCheckStream, "_recovery_checkpoint", checkpoint)
    destination = str(tmp_path / "archive")
    if alternate_spelling:
        destination = os.path.join(destination, ".")
    response = app.test_client().post("/api/import/check-duplicates", json={
        "paths": [str(source)], "sources": [str(source.parent)],
        "destination": destination, "skip_duplicates": False,
    }, buffered=False)
    for frame in response.response:
        if b": checking recovery candidates" in frame:
            response.close()
            break
    else:
        pytest.fail("long recovery work never yielded a cancellation boundary")
    assert checkpoints.count(phase) == 1


@pytest.mark.parametrize("alternate_spelling", [False, True])
def test_recovery_lists_each_folder_once_and_hashes_only_size_matches(
        app_and_db, tmp_path, monkeypatch, alternate_spelling):
    import scanner
    from import_job import collision
    from web import imports

    app, _, _ = app_and_db
    sources = [_make_dated_source(tmp_path, name=f"IMG_{i}.jpg") for i in range(3)]
    folder = tmp_path / "archive" / "2026" / "2026-07-03"
    folder.mkdir(parents=True)
    for source in sources:
        (folder / source.name).write_bytes(b"wrong size")
        (folder / f"{source.stem}_1.jpg").write_bytes(source.read_bytes())
    listings, hashes, guard_probes = [], [], []
    real_guard = collision._is_source_backed_path
    real_scandir, real_hash = os.scandir, scanner.compute_file_hash

    def scandir(path):
        if isinstance(path, (str, os.PathLike)) and Path(path) == folder:
            listings.append(Path(path))
        return real_scandir(path)

    def file_hash(path):
        hashes.append(Path(path))
        return real_hash(path)

    def guard(source, candidate, under_source, **kwargs):
        guard_probes.append(Path(candidate))
        return real_guard(source, candidate, under_source, **kwargs)

    monkeypatch.setattr(collision, "_is_source_backed_path", guard)
    monkeypatch.setattr(imports.os, "scandir", scandir)
    monkeypatch.setattr(scanner, "compute_file_hash", file_hash)
    destination = str(tmp_path / "archive")
    if alternate_spelling:
        destination = os.path.join(destination, ".")
    response = app.test_client().post("/api/import/check-duplicates", json={
        "paths": [str(p) for p in sources], "sources": [str(sources[0].parent)],
        "destination": destination, "skip_duplicates": False,
    })
    assert parse_sse_events(response.data)[-1]["recovered_count"] == 3
    assert len(listings) == 1
    assert len(hashes) == 6  # One matching candidate and one source per file.
    assert all(folder / source.name not in hashes for source in sources)
    assert guard_probes == [folder / f"{source.stem}_1.jpg" for source in sources]


@pytest.mark.parametrize("verify_by_hash", [False, True])
def test_duplicate_check_reports_a_camera_clock_change_on_the_card(
        app_and_db, tmp_path, monkeypatch, verify_by_hash):
    """The clock check uses only the capture times, offsets and file numbers
    the metadata pass already read, and names the frames on each side."""
    from datetime import datetime, timedelta

    import import_dedup

    app, _, _ = app_and_db
    card = tmp_path / "card"
    card.mkdir()
    shots = []
    for i in range(6):  # still on Central time, numbering about to wrap
        shots.append((f"_D85{9996 + i if 9996 + i <= 9999 else 9996 + i - 9999:04d}.NEF",
                      datetime(2026, 1, 25, 12, 53) + timedelta(seconds=30 * i), "-05:00"))
    for i in range(8):  # switched to Pacific a few minutes later
        shots.append((f"_D85{20 + i:04d}.NEF",
                      datetime(2026, 1, 25, 11, 0) + timedelta(seconds=30 * i), "-07:00"))
    times = {}
    for name, captured, offset in shots:
        (card / name).write_bytes(name.encode())
        times[card / name] = (captured, offset)

    # An older shoot has overlapping file numbers from the same camera.
    # It must not add a reset or contribute frames to this shoot's fix.
    older = card / "older"
    older.mkdir()
    for name, captured, offset in shots[-3:]:
        path = older / name
        path.write_bytes(name.encode())
        times[path] = (captured.replace(year=2024), offset)

    def capture_times(paths):
        result = import_dedup.CaptureTimes()
        for path in paths:
            result[path], result.offsets[path] = times[path]
            result.cameras[path] = "NIKON D850"
        return result

    monkeypatch.setattr(import_dedup, "source_capture_timestamps", capture_times)
    response = app.test_client().post("/api/import/check-duplicates", json={
        "paths": [str(path) for path in times],
        "verify_by_hash": verify_by_hash,
        "include_capture_dates": True,
    })
    events = parse_sse_events(response.data)
    [frame] = [e for e in events if "clock_problems" in e]
    [problem] = frame["clock_problems"]
    assert problem["camera"] == "NIKON D850"
    assert "time-zone setting changed" in problem["summary"]
    [fix] = problem["fixes"]
    assert (fix["recorded_offset"], fix["target_offset"], fix["shift_minutes"]) == ("-05:00", "-07:00", -120)
    # Named in shot order, across the 9999 -> 0001 wrap.
    assert (fix["first"], fix["last"]) == ("_D859996.NEF", "_D850002.NEF")
    assert "refs" not in fix
    # The check runs between the metadata pass and the per-file verdicts.
    assert events.index(frame) < next(i for i, e in enumerate(events) if "checked" in e)
