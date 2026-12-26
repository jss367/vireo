"""API tests for /api/duplicates/scan and /api/duplicates/apply."""
import os
from pathlib import Path

import pytest
from services import catalog_deletion, photo_ingest, workspace_folders
from wait import wait_for_job_via_client


def _seed_pair(db, file_hash, fid, name_a="x.jpg", name_b="x (2).jpg"):
    """Seed two dup photos sharing a hash, then undo the hook's auto-reject."""
    p1 = photo_ingest.add_photo(
        db, folder_id=fid, filename=name_a, extension=".jpg",
        file_size=1000, file_mtime=100.0, file_hash=file_hash,
    )
    p2 = photo_ingest.add_photo(
        db, folder_id=fid, filename=name_b, extension=".jpg",
        file_size=1000, file_mtime=200.0, file_hash=file_hash,
    )
    db.conn.execute(
        "UPDATE photos SET flag='none' WHERE file_hash=?", (file_hash,)
    )
    db.conn.commit()
    return p1, p2


def test_scan_endpoint_starts_job(app_and_db):
    """POST /api/duplicates/scan kicks off a background job and returns job_id."""
    app, db = app_and_db
    fid = workspace_folders.add_folder(db, "/tmp/dupscan1")
    _seed_pair(db, "H1", fid)

    client = app.test_client()
    resp = client.post("/api/duplicates/scan")
    assert resp.status_code == 200
    body = resp.get_json()
    assert "job_id" in body
    assert body["job_id"].startswith("duplicate-scan-")


def test_scan_endpoint_job_completes_with_proposals(app_and_db):
    """The spawned job completes and stores proposals in its result."""
    app, db = app_and_db
    fid = workspace_folders.add_folder(db, "/tmp/dupscan2")
    _seed_pair(db, "HSCAN", fid)

    client = app.test_client()
    resp = client.post("/api/duplicates/scan")
    job_id = resp.get_json()["job_id"]

    data = wait_for_job_via_client(client, job_id)
    assert data["status"] == "completed"
    result = data["result"]
    assert result["group_count"] >= 1
    hashes = [p["file_hash"] for p in result["proposals"]]
    assert "HSCAN" in hashes


def test_apply_endpoint_rejects_losers(app_and_db):
    """POST /api/duplicates/apply flags the losers as rejected."""
    app, db = app_and_db
    fid = workspace_folders.add_folder(db, "/tmp/dupapply1")
    p1, p2 = _seed_pair(db, "H2", fid, name_a="y.jpg", name_b="y (2).jpg")

    client = app.test_client()
    resp = client.post("/api/duplicates/apply", json={"hashes": ["H2"]})
    assert resp.status_code == 200
    body = resp.get_json()
    assert body["rejected_count"] == 1
    # Every apply response carries the deferred-hashes list so the UI can
    # keep offline-deferred groups on the page.
    assert body["deferred_hashes"] == []

    flag1 = db.conn.execute("SELECT flag FROM photos WHERE id=?", (p1,)).fetchone()["flag"]
    flag2 = db.conn.execute("SELECT flag FROM photos WHERE id=?", (p2,)).fetchone()["flag"]
    assert flag1 != "rejected"
    assert flag2 == "rejected"


def test_apply_endpoint_reports_offline_deferred_hashes(app_and_db, monkeypatch):
    """When ``resolution_plan`` defers a hash because a candidate is on an
    offline volume, the route must report the hash in ``deferred_hashes``
    (not silently drop it under a zero rejected_count) so the UI keeps the
    group on the page instead of clearing it behind a success toast.
    """
    from repositories import duplicates as duplicates_repo

    app, db = app_and_db
    nas_fid = workspace_folders.add_folder(db, "/tmp/dupapply_nas")
    local_fid = workspace_folders.add_folder(db, "/tmp/dupapply_local")
    _seed_pair(db, "HOFF", nas_fid, name_a="a.jpg", name_b="a-nas.jpg")
    # Add a second, entirely-reachable hash so we can prove the deferral
    # is per-hash: the reachable group resolves, the offline group is
    # returned as deferred.
    _seed_pair(db, "HREACH", local_fid, name_a="b.jpg", name_b="b-2.jpg")

    monkeypatch.setattr(
        duplicates_repo, "_volume_offline",
        lambda path: path.startswith("/tmp/dupapply_nas"),
    )

    client = app.test_client()
    resp = client.post(
        "/api/duplicates/apply", json={"hashes": ["HOFF", "HREACH"]},
    )
    assert resp.status_code == 200
    body = resp.get_json()
    assert body["deferred_hashes"] == ["HOFF"]
    # The reachable hash still resolved (1 loser rejected).
    assert body["rejected_count"] == 1
    # Nothing under the offline hash was rejected — the reachable
    # copy is intact until the volume returns.
    flags = [
        r["flag"] for r in db.conn.execute(
            "SELECT flag FROM photos WHERE file_hash='HOFF'",
        )
    ]
    assert flags == ["none", "none"]


def test_apply_endpoint_rejects_only_losers_not_all_but_one(app_and_db):
    """With a 3-way dup, exactly the resolver-picked losers are rejected."""
    app, db = app_and_db
    fid = workspace_folders.add_folder(db, "/tmp/dupapply2")
    p1 = photo_ingest.add_photo(
        db, folder_id=fid, filename="z.jpg", extension=".jpg",
        file_size=1000, file_mtime=100.0,
    )
    p2 = photo_ingest.add_photo(
        db, folder_id=fid, filename="z (2).jpg", extension=".jpg",
        file_size=1000, file_mtime=100.0,
    )
    p3 = photo_ingest.add_photo(
        db, folder_id=fid, filename="z copy.jpg", extension=".jpg",
        file_size=1000, file_mtime=100.0,
    )
    db.conn.execute(
        "UPDATE photos SET file_hash='H3', flag='none' WHERE id IN (?, ?, ?)",
        (p1, p2, p3),
    )
    db.conn.commit()

    client = app.test_client()
    resp = client.post("/api/duplicates/apply", json={"hashes": ["H3"]})
    assert resp.status_code == 200
    assert resp.get_json()["rejected_count"] == 2

    # Clean filename p1 wins; the two dirty ones get rejected.
    flag1 = db.conn.execute("SELECT flag FROM photos WHERE id=?", (p1,)).fetchone()["flag"]
    flag2 = db.conn.execute("SELECT flag FROM photos WHERE id=?", (p2,)).fetchone()["flag"]
    flag3 = db.conn.execute("SELECT flag FROM photos WHERE id=?", (p3,)).fetchone()["flag"]
    assert flag1 != "rejected"
    assert flag2 == "rejected"
    assert flag3 == "rejected"


def test_apply_endpoint_skips_already_resolved_hash(app_and_db):
    """If only one non-rejected row remains, skip — return 0 rejects."""
    app, db = app_and_db
    fid = workspace_folders.add_folder(db, "/tmp/dupapply3")
    # Hook auto-rejects one; leave as-is so only 1 non-rejected row remains.
    photo_ingest.add_photo(
        db, folder_id=fid, filename="w.jpg", extension=".jpg",
        file_size=1000, file_mtime=100.0, file_hash="H4",
    )
    photo_ingest.add_photo(
        db, folder_id=fid, filename="w (2).jpg", extension=".jpg",
        file_size=1000, file_mtime=100.0, file_hash="H4",
    )

    client = app.test_client()
    resp = client.post("/api/duplicates/apply", json={"hashes": ["H4"]})
    assert resp.status_code == 200
    assert resp.get_json()["rejected_count"] == 0


def test_apply_endpoint_missing_hashes_returns_400(app_and_db):
    """Missing 'hashes' key -> 400."""
    app, _ = app_and_db
    client = app.test_client()
    resp = client.post("/api/duplicates/apply", json={})
    assert resp.status_code == 400
    assert "error" in resp.get_json()


def test_apply_endpoint_empty_hashes_returns_400(app_and_db):
    """Empty list -> 400."""
    app, _ = app_and_db
    client = app.test_client()
    resp = client.post("/api/duplicates/apply", json={"hashes": []})
    assert resp.status_code == 400


def test_apply_endpoint_non_list_hashes_returns_400(app_and_db):
    """Non-list 'hashes' value -> 400."""
    app, _ = app_and_db
    client = app.test_client()
    resp = client.post("/api/duplicates/apply", json={"hashes": "H1"})
    assert resp.status_code == 400


def test_apply_endpoint_no_json_body_returns_400(app_and_db):
    """Missing body entirely -> 400."""
    app, _ = app_and_db
    client = app.test_client()
    resp = client.post("/api/duplicates/apply")
    assert resp.status_code == 400


def test_apply_endpoint_bad_entry_in_list_returns_400(app_and_db):
    """Any non-string or empty-string entry in the list -> 400 (no silent skip)."""
    app, _ = app_and_db
    client = app.test_client()
    resp = client.post(
        "/api/duplicates/apply",
        json={"hashes": ["H1", 42, "", "H2"]},
    )
    assert resp.status_code == 400
    assert "error" in resp.get_json()


# ---------------------------------------------------------------------------
# /api/duplicates/delete-loser-files
# ---------------------------------------------------------------------------

def _seed_pair_with_real_files(db, tmp_path, file_hash):
    """Create two real on-disk files (so trash can succeed) and matching DB rows
    with the same hash, with the second auto-rejected by the hook.

    Returns (winner_id, loser_id, winner_path, loser_path).
    """
    folder = tmp_path / f"d_{file_hash}"
    folder.mkdir()
    winner_path = folder / "owl.jpg"
    loser_path = folder / "owl-2.jpg"
    winner_path.write_bytes(b"x" * 100)
    loser_path.write_bytes(b"x" * 100)

    fid = workspace_folders.add_folder(db, str(folder))
    p1 = photo_ingest.add_photo(db, folder_id=fid, filename="owl.jpg", extension=".jpg",
                      file_size=100, file_mtime=100.0, file_hash=file_hash)
    p2 = photo_ingest.add_photo(db, folder_id=fid, filename="owl-2.jpg", extension=".jpg",
                      file_size=100, file_mtime=200.0, file_hash=file_hash)
    # Hook auto-rejects owl-2 (clean filename wins).
    flag1 = db.conn.execute("SELECT flag FROM photos WHERE id=?", (p1,)).fetchone()["flag"]
    flag2 = db.conn.execute("SELECT flag FROM photos WHERE id=?", (p2,)).fetchone()["flag"]
    assert flag1 != "rejected"
    assert flag2 == "rejected"
    return p1, p2, str(winner_path), str(loser_path)


@pytest.mark.parametrize("network", [False, True])
@pytest.mark.parametrize("changed", ["keeper", "rejected"])
def test_cleanup_refuses_replaced_duplicate(app_and_db, tmp_path, fake_trash, network, changed):
    app, db = app_and_db
    keeper, rejected, first, second = _seed_pair_with_real_files(db, tmp_path, "REPLACED")
    fake_trash.report_network_roots([os.path.dirname(first)] if network else [])
    path = first if changed == "keeper" else second
    # An external editor can preserve size and modification time.
    old = os.stat(path)
    Path(path).write_bytes(b"x" * 99 + b"y")
    os.utime(path, ns=(old.st_atime_ns, old.st_mtime_ns))
    requested = []

    def record_trash(paths, **kwargs):
        requested.extend(paths)
        return len(paths), set(paths), []

    fake_trash.handle_trash(record_trash)
    response = app.test_client().post("/api/duplicates/delete-loser-files", json={"photo_ids": [rejected]})
    assert response.status_code == 200
    assert response.json["trashed"] == 0
    assert response.json["skipped"][0]["id"] == rejected
    assert not requested
    assert db.photos.get(keeper) and db.photos.get(rejected)


@pytest.mark.parametrize("old_rating", [None, 1])
def test_keep_syncs_promoted_rating_to_new_keeper(app_and_db, tmp_path, old_rating):
    from services.photo_review import PhotoReviewService
    from sync import sync_to_xmp
    from xmp import read_sync_preview_metadata, write_sidecar

    app, db = app_and_db
    keeper, rejected, first, second = _seed_pair_with_real_files(db, tmp_path, "MERGERATING")
    for path in (first, second):
        write_sidecar(str(Path(path).with_suffix(".xmp")), flat_keywords=set(), hierarchical_keywords=set())
    review = PhotoReviewService(db)
    if old_rating is not None:
        review.set_rating(rejected, old_rating)
    review.set_rating(keeper, 5)
    response = app.test_client().post("/api/duplicates/keep", json={"photo_id": rejected})
    assert response.status_code == 200
    assert db.photos.get(rejected)["rating"] == 5
    assert [row["value"] for row in db.pending_changes.list_all()
            if row["photo_id"] == rejected and row["change_type"] == "rating"] == ["5"]
    assert sync_to_xmp(db)["ok"]
    assert read_sync_preview_metadata(str(Path(second).with_suffix(".xmp")))["rating"] == "5"


def test_delete_loser_files_trashes_loser_and_keeps_winner(app_and_db, tmp_path):
    """The endpoint trashes the rejected loser's file but leaves the kept winner."""
    app, db = app_and_db
    w, l, winner_path, loser_path = _seed_pair_with_real_files(db, tmp_path, "TRASH1")

    import os
    assert os.path.isfile(loser_path)

    client = app.test_client()
    resp = client.post(
        "/api/duplicates/delete-loser-files",
        json={"photo_ids": [l]},
    )
    assert resp.status_code == 200
    body = resp.get_json()
    assert body["trashed"] == 1
    assert body["skipped"] == []
    assert body["failed"] == []
    # File is gone from its original location (sent to Trash).
    assert not os.path.isfile(loser_path)
    # Winner file is untouched.
    assert os.path.isfile(winner_path)
    # Loser DB row is gone — without this the disk-cleanup-summary count
    # would keep counting it forever and the navbar banner would re-show
    # on every page load. Winner row stays so existing photo_id references
    # (collections, edits) keep resolving.
    loser_row = db.conn.execute(
        "SELECT 1 FROM photos WHERE id=?", (l,),
    ).fetchone()
    assert loser_row is None
    winner_row = db.conn.execute(
        "SELECT 1 FROM photos WHERE id=?", (w,),
    ).fetchone()
    assert winner_row is not None


def test_delete_loser_files_reports_send2trash_error_off_mac(
    app_and_db, tmp_path, monkeypatch
):
    """Off macOS, a send2trash failure surfaces its real error to the client
    rather than the macOS-only Finder fallback guard message.

    Regression: guarding trash_via_finder to raise on non-mac meant the
    caller's except reported "Finder trash fallback is only available on
    macOS" in failed[].error, hiding the actionable send2trash cause.
    """
    import os
    import sys

    import send2trash as s2t

    app, db = app_and_db
    _w, l, _wp, loser_path = _seed_pair_with_real_files(db, tmp_path, "TRASHERR")

    monkeypatch.setattr(sys, "platform", "linux")

    def boom(path):
        raise OSError("Permission denied: read-only file system")

    monkeypatch.setattr(s2t, "send2trash", boom)

    client = app.test_client()
    resp = client.post(
        "/api/duplicates/delete-loser-files",
        json={"photo_ids": [l]},
    )
    assert resp.status_code == 200
    body = resp.get_json()
    assert body["trashed"] == 0
    assert len(body["failed"]) == 1
    err = body["failed"][0]["error"]
    assert "Permission denied" in err
    assert "Finder" not in err
    # Trash failed, so the file must still be on disk.
    assert os.path.isfile(loser_path)


def test_delete_loser_files_drops_summary_count_after_trash(app_and_db, tmp_path):
    """After a successful trash, /disk-cleanup-summary count must drop.

    Locks in the bug-fix contract: counting all anchored rejected rows
    without a presence check would inflate the count forever — even after
    Vireo's own trash endpoint cleaned the files. The endpoint compensates
    by deleting the row after trash so the next summary call reflects
    reality.
    """
    app, db = app_and_db
    _w, l, _wp, _lp = _seed_pair_with_real_files(db, tmp_path, "TRASH4")

    client = app.test_client()
    pre = client.get("/api/duplicates/disk-cleanup-summary").get_json()
    assert pre["count"] == 1

    client.post("/api/duplicates/delete-loser-files", json={"photo_ids": [l]})

    post = client.get("/api/duplicates/disk-cleanup-summary").get_json()
    assert post["count"] == 0
    assert post["total_size"] == 0


def test_delete_loser_files_refuses_non_rejected_photo(app_and_db, tmp_path):
    """Trying to trash a non-rejected photo's file is skipped, not executed."""
    app, db = app_and_db
    w, _l, winner_path, _loser_path = _seed_pair_with_real_files(db, tmp_path, "TRASH2")

    import os
    client = app.test_client()
    resp = client.post(
        "/api/duplicates/delete-loser-files",
        json={"photo_ids": [w]},
    )
    assert resp.status_code == 200
    body = resp.get_json()
    assert body["trashed"] == 0
    assert len(body["skipped"]) == 1
    assert body["skipped"][0]["reason"] == "photo is not rejected"
    # Winner file untouched.
    assert os.path.isfile(winner_path)


def test_delete_loser_files_refuses_when_no_kept_anchor(app_and_db, tmp_path):
    """If a hash has no non-rejected photo, the rejected row isn't a duplicate
    loser and the endpoint must not trash its file."""
    app, db = app_and_db

    folder = tmp_path / "lonely"
    folder.mkdir()
    src = folder / "lonely.jpg"
    src.write_bytes(b"y" * 100)

    fid = workspace_folders.add_folder(db, str(folder))
    pid = photo_ingest.add_photo(db, folder_id=fid, filename="lonely.jpg", extension=".jpg",
                       file_size=100, file_mtime=100.0, file_hash="HALONE")
    # Reject the only copy (e.g. user manually rejected it for non-duplicate reasons).
    db.conn.execute("UPDATE photos SET flag='rejected' WHERE id=?", (pid,))
    db.conn.commit()

    import os
    client = app.test_client()
    resp = client.post(
        "/api/duplicates/delete-loser-files",
        json={"photo_ids": [pid]},
    )
    assert resp.status_code == 200
    body = resp.get_json()
    assert body["trashed"] == 0
    assert len(body["skipped"]) == 1
    assert body["skipped"][0]["reason"] == "no duplicate winner exists"
    # File stays — must not be trashed without a winner anchor.
    assert os.path.isfile(str(src))


def test_delete_loser_files_handles_already_missing_file(app_and_db, tmp_path):
    """If the on-disk file was already removed (e.g. user trashed it manually),
    the endpoint reports 'file already missing' but still drops the orphan
    DB row so the disk-cleanup-summary stops re-counting it.
    """
    app, db = app_and_db
    _w, l, _wp, loser_path = _seed_pair_with_real_files(db, tmp_path, "TRASH3")

    import os
    os.remove(loser_path)
    assert not os.path.isfile(loser_path)

    client = app.test_client()
    resp = client.post(
        "/api/duplicates/delete-loser-files",
        json={"photo_ids": [l]},
    )
    assert resp.status_code == 200
    body = resp.get_json()
    assert body["trashed"] == 0
    assert any(
        s["id"] == l and s["reason"] == "file already missing"
        for s in body["skipped"]
    )
    # Orphan row is gone so the next summary poll won't keep re-counting it.
    loser_row = db.conn.execute(
        "SELECT 1 FROM photos WHERE id=?", (l,),
    ).fetchone()
    assert loser_row is None


def test_delete_loser_files_chunks_large_id_lists(app_and_db, tmp_path, monkeypatch):
    """Bulk cleanup with id counts above ``_SQL_PARAM_CHUNK`` must not raise.

    SQLite's legacy ``SQLITE_MAX_VARIABLE_NUMBER`` cap is 999, so packaging
    the entire id list into a single IN clause would fail on those builds
    before any file gets trashed. We patch the chunk size down to 2 to cover
    the chunking path without seeding 1000 photos: the test still proves the
    endpoint splits the query.

    The duplicates blueprint calls ``sql_chunks.chunked``, whose chunk size
    is a default argument bound when the function was defined. Patching the
    ``SQL_PARAM_CHUNK`` constant therefore changes nothing; patching the
    function's defaults reaches the same object the blueprint calls.
    """
    import os

    import sql_chunks

    monkeypatch.setattr(sql_chunks.chunked, "__defaults__", (2,))
    # Guard against the patch silently becoming a no-op again.
    assert [len(c) for c in sql_chunks.chunked(list(range(5)))] == [2, 2, 1]

    app, db = app_and_db
    loser_ids = []
    loser_paths = []
    # 5 dup pairs > chunk size of 2, so the lookup SELECT and the
    # delete_photos call both have to iterate.
    for i in range(5):
        _w, l, _wp, lp = _seed_pair_with_real_files(db, tmp_path, f"CHUNK{i}")
        loser_ids.append(l)
        loser_paths.append(lp)

    client = app.test_client()
    resp = client.post(
        "/api/duplicates/delete-loser-files",
        json={"photo_ids": loser_ids},
    )
    assert resp.status_code == 200
    body = resp.get_json()
    assert body["trashed"] == 5
    assert body["failed"] == []
    # All loser files trashed and all rows gone — proving each chunk got
    # processed end-to-end (lookup + trash + delete) rather than only the
    # first 2 succeeding.
    for p in loser_paths:
        assert not os.path.isfile(p)
    placeholders = ",".join("?" * len(loser_ids))
    remaining = db.conn.execute(
        f"SELECT COUNT(*) FROM photos WHERE id IN ({placeholders})",
        loser_ids,
    ).fetchone()[0]
    assert remaining == 0


def test_delete_loser_files_validates_input(app_and_db):
    app, _ = app_and_db
    client = app.test_client()

    # Missing body
    assert client.post("/api/duplicates/delete-loser-files").status_code == 400
    # Missing photo_ids
    assert client.post(
        "/api/duplicates/delete-loser-files", json={},
    ).status_code == 400
    # Empty list
    assert client.post(
        "/api/duplicates/delete-loser-files", json={"photo_ids": []},
    ).status_code == 400
    # Non-int entry
    assert client.post(
        "/api/duplicates/delete-loser-files", json={"photo_ids": ["abc"]},
    ).status_code == 400
    # Booleans must be rejected: ``isinstance(True, int)`` is True in Python,
    # so a naive int-only check would silently accept ``[true]`` and treat
    # it as photo id 1 — which could trash whichever rejected row happens
    # to live at that id.
    assert client.post(
        "/api/duplicates/delete-loser-files", json={"photo_ids": [True]},
    ).status_code == 400
    assert client.post(
        "/api/duplicates/delete-loser-files", json={"photo_ids": [False]},
    ).status_code == 400


def test_delete_loser_files_skips_isfile_preflight_on_network_paths(
    app_and_db, tmp_path, monkeypatch, fake_trash,
):
    """Duplicate cleanup must never stat a network path from the request
    thread. On an unhealthy SMB share ``os.path.isfile`` can block
    indefinitely, and a failed stat would be misread as "already missing"
    and drop the DB row for a photo that reappears when the mount comes
    back. Classify the path via the bounded mount table first and hand
    network candidates straight to ``trash_paths``.
    """
    import os


    app, db = app_and_db
    _w, l, _wp, loser_path = _seed_pair_with_real_files(db, tmp_path, "NETDUP")

    # Advertise the loser's folder as a network mount so the classifier
    # routes it through the safe path.
    volume_root = os.path.dirname(loser_path)
    fake_trash.report_network_roots({volume_root})

    real_isfile = os.path.isfile
    stat_calls = []

    def guarded_isfile(path):
        stat_calls.append(path)
        if path == loser_path:
            raise AssertionError(
                "network path must not reach os.path.isfile in the endpoint",
            )
        return real_isfile(path)

    monkeypatch.setattr(os.path, "isfile", guarded_isfile)

    trash_calls = []

    def record_trash(
        paths, progress_callback=None, already_missing_out=None,
        network_roots=None,
    ):
        trash_calls.append(list(paths))
        for path in paths:
            if real_isfile(path):
                os.remove(path)
        return len(paths), set(paths), []

    fake_trash.handle_trash(record_trash)

    client = app.test_client()
    resp = client.post(
        "/api/duplicates/delete-loser-files",
        json={"photo_ids": [l]},
    )
    assert resp.status_code == 200
    body = resp.get_json()
    assert body["trashed"] == 1
    assert body["failed"] == []
    # Endpoint delegated the loser's network path to trash_paths without
    # first stat'ing it — the safety-net assertion in guarded_isfile would
    # have failed the test otherwise.
    assert trash_calls == [[loser_path]]
    # DB row was still dropped so the summary count reflects the delete.
    assert db.conn.execute(
        "SELECT 1 FROM photos WHERE id=?", (l,),
    ).fetchone() is None


@pytest.mark.parametrize("snapshot", ["custom mount", None])
def test_delete_loser_files_hands_its_mount_snapshot_to_trash(
    app_and_db, tmp_path, fake_trash, snapshot,
):
    """The endpoint classifies losers against one mount-table snapshot and
    passes that snapshot, including an explicit ``None`` for a failed query,
    to ``trash_paths``. Leaving it out would make ``trash_paths`` query the
    mount table again; if that second query succeeds after the share
    detached, a custom mount point (``/Users/me/mnt/photos``) the endpoint
    already routed as network-backed would be reclassified as local, and the
    unbounded in-process I/O this routing exists to prevent would follow.
    """
    app, db = app_and_db
    _w, loser, _wp, loser_path = _seed_pair_with_real_files(db, tmp_path, "SNAPSHOT")
    roots = {os.path.dirname(loser_path)} if snapshot else None
    fake_trash.report_network_roots(roots)

    def trash_loser(paths, **_kwargs):
        for path in paths:
            os.remove(path)
        return len(paths), set(paths), []

    fake_trash.handle_trash(trash_loser)

    resp = app.test_client().post(
        "/api/duplicates/delete-loser-files", json={"photo_ids": [loser]},
    )

    assert resp.status_code == 200
    assert resp.get_json()["trashed"] == 1
    assert fake_trash.trashed_paths == [[loser_path]]
    call = fake_trash.trash_calls[0]
    assert "network_roots" in call.kwargs
    assert call.kwargs["network_roots"] is roots


def test_delete_loser_files_reports_already_missing_network_losers_as_skipped(
    app_and_db, tmp_path, monkeypatch, fake_trash,
):
    """A network loser that is already absent on the still-mounted share must
    produce an explicit terminal outcome. Without preserving the "file
    already missing" signal, ``trash_paths`` would return the path in
    ``successful`` with ``trashed=0`` and the endpoint would answer
    ``{trashed: 0, skipped: [], failed: []}`` — the UI's
    ``trashOneLoserFile`` has no matching branch and the card stays stuck
    on "Moving to Trash..." even though cleanup finished.
    """
    import os


    app, db = app_and_db
    _w, l, _wp, loser_path = _seed_pair_with_real_files(db, tmp_path, "NETMISS")
    os.remove(loser_path)

    # Advertise the loser's folder as a network mount so the endpoint
    # routes it through trash_paths without stat'ing it first.
    volume_root = os.path.dirname(loser_path)
    fake_trash.report_network_roots({volume_root})

    # Real trash_paths behaviour when Finder reports "missing" for a
    # still-mounted network volume: path lands in ``successful`` but
    # ``moved`` is zero, and ``already_missing_out`` is populated.
    def already_missing_trash(
        paths, progress_callback=None, already_missing_out=None,
        network_roots=None,
    ):
        paths = list(paths)
        if already_missing_out is not None:
            already_missing_out.update(paths)
        return 0, set(paths), []

    fake_trash.handle_trash(already_missing_trash)

    client = app.test_client()
    resp = client.post(
        "/api/duplicates/delete-loser-files",
        json={"photo_ids": [l]},
    )
    assert resp.status_code == 200
    body = resp.get_json()
    # The endpoint surfaces the terminal state as "file already missing"
    # (same wording as the local branch) — the UI has a matching case
    # that clears "Moving to Trash..." and the card is no longer stuck.
    assert any(
        s["id"] == l and s["reason"] == "file already missing"
        for s in body["skipped"]
    ), body
    assert body["trashed"] == 0
    assert body["failed"] == []
    # The network loser went to the Trash call instead of a local stat.
    assert fake_trash.trashed_paths == [[loser_path]]
    # DB row is dropped so the disk-cleanup-summary count reflects it.
    assert db.conn.execute(
        "SELECT 1 FROM photos WHERE id=?", (l,),
    ).fetchone() is None


# ---------------------------------------------------------------------------
# /api/duplicates/disk-cleanup-summary
# ---------------------------------------------------------------------------

def test_disk_cleanup_summary_counts_only_anchored_rejections(app_and_db):
    """Counts rejected photos whose hash is held by a non-rejected anchor.
    Excludes purely-rejected hashes (manual rejections, no duplicate winner).
    """
    app, db = app_and_db
    fid = workspace_folders.add_folder(db, "/tmp/clsum")
    # Anchored loser: 1 kept + 1 rejected sharing a hash.
    photo_ingest.add_photo(db, folder_id=fid, filename="a.jpg", extension=".jpg",
                 file_size=1000, file_mtime=1.0, file_hash="HCLEAN")
    photo_ingest.add_photo(db, folder_id=fid, filename="a-2.jpg", extension=".jpg",
                 file_size=2000, file_mtime=2.0, file_hash="HCLEAN")
    # Hook auto-rejected a-2; counted size = 2000.

    # Unrelated rejected row (no hash twin) — must NOT be counted.
    pid_lone = photo_ingest.add_photo(db, folder_id=fid, filename="lonely.jpg", extension=".jpg",
                            file_size=9999, file_mtime=3.0, file_hash="HLONE")
    db.conn.execute("UPDATE photos SET flag='rejected' WHERE id=?", (pid_lone,))
    db.conn.commit()

    client = app.test_client()
    resp = client.get("/api/duplicates/disk-cleanup-summary")
    assert resp.status_code == 200
    body = resp.get_json()
    assert body["count"] == 1
    assert body["total_size"] == 2000


def test_disk_cleanup_summary_zero_when_clean(app_and_db):
    """Returns count=0 when there's nothing to clean."""
    app, _ = app_and_db
    client = app.test_client()
    resp = client.get("/api/duplicates/disk-cleanup-summary")
    assert resp.status_code == 200
    body = resp.get_json()
    assert body["count"] == 0
    assert body["total_size"] == 0


def test_cleanup_matches_banner_without_saved_scan_or_disk_checks(app_and_db, monkeypatch):
    """The banner's copies are reviewable even when no duplicate scan exists."""
    import duplicate_scan

    app, db = app_and_db
    fid = workspace_folders.add_folder(db, "/tmp/cleanup-catalog")
    kept, rejected = _seed_pair(db, "HCATALOG", fid)
    db.conn.execute("UPDATE photos SET flag='rejected' WHERE id=?", (rejected,))
    unrelated = photo_ingest.add_photo(db, folder_id=fid, filename="unrelated.jpg", file_hash="HUNRELATED",
                             extension=".jpg", file_size=1000, file_mtime=100.0)
    db.conn.execute("UPDATE photos SET flag='rejected' WHERE id=?", (unrelated,))
    db.conn.commit()

    def no_disk_check(*args):
        raise AssertionError("Loading catalog cleanup must not check disk availability")

    monkeypatch.setattr(duplicate_scan, "_row_to_info", no_disk_check)
    client = app.test_client()
    assert client.get("/api/duplicates/last-scan").get_json() == {"found": False}
    result = client.get("/api/duplicates/cleanup").get_json()
    summary = client.get("/api/duplicates/disk-cleanup-summary").get_json()
    assert result["catalog_cleanup"] is True
    assert result["resolved_loser_count"] == summary["count"] == 1
    proposal, = result["proposals"]
    assert proposal["winner"]["id"] == kept
    assert [p["id"] for p in proposal["losers"]] == [rejected]
    assert "exists" not in proposal["winner"]
    assert "exists" not in proposal["losers"][0]
    assert db.photos.get(rejected)["flag"] == "rejected"
    assert db.job_history.last_completed_with_result("duplicate-scan") is None


def test_cleanup_includes_all_kept_anchors_and_refreshes_catalog(app_and_db):
    """Rejected twins remain visible even with several non-rejected copies."""
    app, db = app_and_db
    fid = workspace_folders.add_folder(db, "/tmp/cleanup-multiple-kept")
    a, b = _seed_pair(db, "HMULTIPLE", fid)
    c = photo_ingest.add_photo(db, folder_id=fid, filename="third.jpg", file_hash="HMULTIPLE",
                     extension=".jpg", file_size=1000, file_mtime=100.0)
    db.conn.execute("UPDATE photos SET flag='none' WHERE file_hash='HMULTIPLE'")
    db.conn.execute("UPDATE photos SET flag='rejected' WHERE id=?", (c,))
    db.conn.commit()
    client = app.test_client()
    result = client.get("/api/duplicates/cleanup").get_json()
    proposal, = result["proposals"]
    assert [proposal["winner"]["id"]] + [p["id"] for p in proposal["other_kept"]] == [a, b]
    assert [p["id"] for p in proposal["losers"]] == [c]
    assert result["resolved_loser_count"] == client.get(
        "/api/duplicates/disk-cleanup-summary"
    ).get_json()["count"]
    # A rejection undone elsewhere disappears immediately on refresh.
    db.conn.execute("UPDATE photos SET flag='none' WHERE id=?", (c,))
    db.conn.commit()
    assert client.get("/api/duplicates/cleanup").get_json()["proposals"] == []


def test_catalog_cleanup_cannot_trash_last_surviving_copy(app_and_db, tmp_path):
    """Catalog-only loading doesn't bypass disk revalidation at deletion."""
    app, db = app_and_db
    fid = workspace_folders.add_folder(db, str(tmp_path))
    kept, rejected = _seed_pair(db, "HMISSINGKEEP", fid)
    copy = tmp_path / "x (2).jpg"
    copy.write_bytes(b"surviving photo")
    db.conn.execute("UPDATE photos SET flag='rejected' WHERE id=?", (rejected,))
    db.conn.commit()
    client = app.test_client()
    proposal, = client.get("/api/duplicates/cleanup").get_json()["proposals"]
    assert proposal["winner"]["id"] == kept
    result = client.post("/api/duplicates/delete-loser-files", json={"photo_ids": [rejected]}).get_json()
    assert result["trashed"] == 0
    assert result["skipped"] == [{"id": rejected, "reason": "no verified distinct duplicate winner exists"}]
    assert copy.read_bytes() == b"surviving photo"
    assert db.photos.get(rejected) is not None


def test_catalog_cleanup_shows_copies_outside_the_library(app_and_db):
    app, db = app_and_db
    db.commit()
    fid = workspace_folders.add_folder(db, "/archive/cleanup")
    kept, rejected = _seed_pair(db, "HARCHIVE", fid)
    db.conn.execute("UPDATE photos SET flag='rejected' WHERE id=?", (rejected,))
    db.conn.commit()
    db.set_photo_edit_recipe(rejected, {"rotation": 90})
    db.commit()
    workspace_folders.remove_workspace_folder(db, db.catalog_key, fid)
    assert db.photos.get(rejected, verify_workspace=True) is None

    result = app.test_client().get("/api/duplicates/cleanup").get_json()
    proposal, = result["proposals"]
    assert proposal["winner"]["id"] == kept
    assert proposal["winner"]["workspaces"] == []
    assert proposal["losers"][0]["id"] == rejected
    assert proposal["losers"][0]["workspaces"] == []
    assert proposal["losers"][0]["edit_recipe"]["rotation"] == 90


# ---------------------------------------------------------------------------
# /api/duplicates/last-scan — restore the most recent completed scan's result
# so navigating away from /duplicates and back doesn't force a rescan.
# ---------------------------------------------------------------------------


def test_last_scan_returns_not_found_when_no_history(app_and_db):
    """No prior scan -> {found: false}."""
    app, _ = app_and_db
    client = app.test_client()
    resp = client.get("/api/duplicates/last-scan")
    assert resp.status_code == 200
    assert resp.get_json() == {"found": False}


def test_last_scan_returns_completed_scan_result(app_and_db):
    """After a scan completes, last-scan returns its proposals."""
    app, db = app_and_db
    fid = workspace_folders.add_folder(db, "/tmp/duplastscan1")
    _seed_pair(db, "HLAST", fid)

    client = app.test_client()
    job_id = client.post("/api/duplicates/scan").get_json()["job_id"]
    wait_for_job_via_client(client, job_id, wait_for_history=True)

    resp = client.get("/api/duplicates/last-scan")
    assert resp.status_code == 200
    body = resp.get_json()
    assert body["found"] is True
    assert body["job_id"] == job_id
    assert body["finished_at"]
    hashes = [p["file_hash"] for p in body["result"]["proposals"]]
    assert "HLAST" in hashes


def test_last_scan_reflects_current_library_membership(app_and_db):
    """Membership displayed for each duplicate follows subsequent folder removal."""
    app, db = app_and_db
    fid = workspace_folders.add_folder(db, "/tmp/dupscanws")
    _seed_pair(db, "HWS", fid)

    client = app.test_client()
    job_id = client.post("/api/duplicates/scan").get_json()["job_id"]
    data = wait_for_job_via_client(client, job_id, wait_for_history=True)
    (proposal,) = [p for p in data["result"]["proposals"] if p["file_hash"] == "HWS"]
    for entry in [proposal["winner"]] + proposal["losers"]:
        assert entry["workspaces"] == ["Library"]

    workspace_folders.remove_workspace_folder(db, db.catalog_key, fid)

    body = client.get("/api/duplicates/last-scan").get_json()
    (proposal,) = [p for p in body["result"]["proposals"] if p["file_hash"] == "HWS"]
    for entry in [proposal["winner"]] + proposal["losers"]:
        assert entry["workspaces"] == []


def test_duplicate_membership_tracks_independent_library_grants(app_and_db):
    """Unlinking the folder keeps only the separately imported copy in All photos."""
    app, db = app_and_db
    folder = workspace_folders.add_folder(db, "/archive/independent")
    first, second = _seed_pair(db, "KEPT", folder)
    with db.transaction():
        db.library.retain_photos([first])
    workspace_folders.remove_workspace_folder(db, db.catalog_key, folder)
    assert not db.library.tools_read_library(db.catalog_key)
    assert db.library.contains(first) and not db.library.contains(second)
    client = app.test_client()
    job_id = client.post("/api/duplicates/scan").json["job_id"]
    scan = wait_for_job_via_client(client, job_id, wait_for_history=True)

    def memberships(result):
        group, = result["proposals"]
        return {row["id"]: row["workspaces"] for row in [group["winner"], *group["losers"]]}

    assert memberships(scan["result"]) == {first: ["Library"], second: []}
    with db.transaction():
        db.conn.execute("INSERT INTO library_folders(folder_id, independent) VALUES (?, 1)", (folder,))
    assert memberships(client.get("/api/duplicates/last-scan").json["result"]) == {
        first: ["Library"], second: ["Library"],
    }
    with db.transaction():
        db.conn.execute("DELETE FROM library_folders WHERE folder_id=?", (folder,))
        db.conn.execute("UPDATE photos SET flag='rejected' WHERE id=?", (second,))
    assert memberships(client.get("/api/duplicates/cleanup").json) == {first: ["Library"], second: []}


def test_last_scan_picks_most_recent_completed(app_and_db):
    """Two scans -> last-scan reflects the newer one."""
    app, db = app_and_db
    fid = workspace_folders.add_folder(db, "/tmp/duplastscan2")
    _seed_pair(db, "HOLD", fid)

    client = app.test_client()
    job1 = client.post("/api/duplicates/scan").get_json()["job_id"]
    wait_for_job_via_client(client, job1, wait_for_history=True)

    # Add another duplicate group then rescan.
    _seed_pair(db, "HNEW", fid, name_a="n.jpg", name_b="n (2).jpg")
    job2 = client.post("/api/duplicates/scan").get_json()["job_id"]
    wait_for_job_via_client(client, job2, wait_for_history=True)

    body = client.get("/api/duplicates/last-scan").get_json()
    assert body["found"] is True
    assert body["job_id"] == job2
    hashes = [p["file_hash"] for p in body["result"]["proposals"]]
    assert "HNEW" in hashes
    assert "HOLD" in hashes  # still present in the library


def test_last_scan_drops_group_whose_extra_copy_id_was_reused(app_and_db, tmp_path):
    """A deleted extra copy's id goes to the next photo added. The restored
    group must not pair the kept photo with that unrelated newcomer."""
    app, db = app_and_db
    for name in ("k.jpg", "k (2).jpg", "r.jpg", "r-2.jpg"):
        (tmp_path / name).write_bytes(b"x")  # buckets list folders on disk
    fid = workspace_folders.add_folder(db, str(tmp_path))
    _seed_pair(db, "HKEEP", fid, name_a="k.jpg", name_b="k (2).jpg")
    _keep, extra = _seed_pair(db, "HREUSE", fid, name_a="r.jpg", name_b="r-2.jpg")

    client = app.test_client()
    job_id = client.post("/api/duplicates/scan").get_json()["job_id"]
    wait_for_job_via_client(client, job_id, wait_for_history=True)

    first = client.get("/api/duplicates/last-scan").get_json()["result"]
    assert sorted(first["buckets"][0]["file_hashes"]) == ["HKEEP", "HREUSE"]
    assert first["stale_group_count"] == 0

    catalog_deletion.delete_photos(db, [extra])
    newcomer = photo_ingest.add_photo(
        db, folder_id=fid, filename="unrelated.jpg", extension=".jpg",
        file_size=5000, file_mtime=300.0, file_hash="HOTHER",
    )
    assert newcomer == extra  # SQLite reused the freed id

    result = client.get("/api/duplicates/last-scan").get_json()["result"]
    assert [p["file_hash"] for p in result["proposals"]] == ["HKEEP"]
    assert result["stale_group_count"] == 1
    assert result["group_count"] == 1
    assert [h for b in result["buckets"] for h in b["file_hashes"]] == ["HKEEP"]


def _scan_and_restore(client):
    job_id = client.post("/api/duplicates/scan").get_json()["job_id"]
    wait_for_job_via_client(client, job_id, wait_for_history=True)
    return client.get("/api/duplicates/last-scan").get_json()["result"]


def test_last_scan_reports_up_to_date_when_catalog_unchanged(app_and_db):
    """A restored scan the catalog still matches needs no rescan."""
    app, db = app_and_db
    fid = workspace_folders.add_folder(db, "/tmp/duplastscanfresh")
    _seed_pair(db, "HFRESH", fid)

    result = _scan_and_restore(app.test_client())
    assert result["new_group_count"] == 0
    assert result["changed_group_count"] == 0


def test_last_scan_counts_groups_added_since_the_scan(app_and_db):
    """A duplicate imported after the scan is one a rescan would show."""
    app, db = app_and_db
    fid = workspace_folders.add_folder(db, "/tmp/duplastscanadded")
    _seed_pair(db, "HBEFORE", fid)
    client = app.test_client()
    _scan_and_restore(client)

    _seed_pair(db, "HAFTER", fid, name_a="n.jpg", name_b="n (2).jpg")

    result = client.get("/api/duplicates/last-scan").get_json()["result"]
    assert result["new_group_count"] == 1
    assert result["changed_group_count"] == 0


def test_last_scan_counts_groups_resolved_or_grown_since_the_scan(app_and_db):
    """A decision applied since, or another copy of the same file, changes
    what a rescan would show for that group."""
    app, db = app_and_db
    fid = workspace_folders.add_folder(db, "/tmp/duplastscanchanged")
    _seed_pair(db, "HAPPLIED", fid)
    _seed_pair(db, "HGROWN", fid, name_a="g.jpg", name_b="g (2).jpg")
    _seed_pair(db, "HSAME", fid, name_a="s.jpg", name_b="s (2).jpg")
    client = app.test_client()
    _scan_and_restore(client)

    client.post("/api/duplicates/apply", json={"hashes": ["HAPPLIED"]})
    photo_ingest.add_photo(
        db, folder_id=fid, filename="g (3).jpg", extension=".jpg",
        file_size=1000, file_mtime=300.0, file_hash="HGROWN",
    )
    db.conn.execute("UPDATE photos SET flag='none' WHERE file_hash='HGROWN'")
    db.conn.commit()

    result = client.get("/api/duplicates/last-scan").get_json()["result"]
    assert result["new_group_count"] == 0
    assert result["changed_group_count"] == 2


def test_last_scan_shows_resolved_group_whose_winner_was_swapped(app_and_db):
    """A later flag edit (or "Keep this copy instead") that swaps which copy
    is kept and which is rejected is shown as the catalog has it now.

    The stored proposal names the old winner; served as-is, its KEEP badge
    and cleanup controls would sit on the wrong copies. The restored group
    is re-pointed at the copy kept now, so a rescan would show nothing new.
    """
    app, db = app_and_db
    fid = workspace_folders.add_folder(db, "/tmp/duplastscanswap")
    kept, rejected = _seed_pair(
        db, "HSWAP", fid, name_a="s.jpg", name_b="s (2).jpg",
    )
    # Apply the first scan so the group becomes resolved (``kept`` wins).
    client = app.test_client()
    _scan_and_restore(client)
    client.post("/api/duplicates/apply", json={"hashes": ["HSWAP"]})
    _scan_and_restore(client)

    # Swap flags: un-reject the former loser, reject the former winner.
    db.conn.execute(
        "UPDATE photos SET flag='rejected' WHERE id=?", (kept,),
    )
    db.conn.execute(
        "UPDATE photos SET flag='none' WHERE id=?", (rejected,),
    )
    db.conn.commit()

    result = client.get("/api/duplicates/last-scan").get_json()["result"]
    (proposal,) = result["proposals"]
    assert proposal["winner"]["id"] == rejected
    assert "rejected" not in proposal["winner"]
    assert [(l["id"], l["rejected"], l["reason"]) for l in proposal["losers"]] == [
        (kept, True, "kept another copy instead"),
    ]
    assert result["new_group_count"] == 0
    assert result["changed_group_count"] == 0

    # A fresh scan agrees, and labels the copy the resolver would have kept.
    rescanned = _scan_and_restore(client)
    (proposal,) = rescanned["proposals"]
    assert proposal["winner"]["id"] == rejected
    assert proposal["losers"][0]["reason"] == "kept another copy instead"


def test_last_scan_counts_unresolved_group_whose_winner_would_change(app_and_db):
    """An mtime refreshed since the scan can make the resolver keep the other
    copy; apply would follow the new pick, so the shown KEEP is out of date."""
    app, db = app_and_db
    fid = workspace_folders.add_folder(db, "/tmp/duplastscanmtime")
    older, newer = _seed_pair(db, "HMTIME", fid, name_a="a.jpg", name_b="b.jpg")
    client = app.test_client()
    first = _scan_and_restore(client)
    (proposal,) = first["proposals"]
    assert proposal["winner"]["id"] == older  # same-length paths: older mtime wins
    assert first["changed_group_count"] == 0

    db.conn.execute("UPDATE photos SET file_mtime = 300.0 WHERE id = ?", (older,))
    db.conn.commit()

    result = client.get("/api/duplicates/last-scan").get_json()["result"]
    assert result["changed_group_count"] == 1


def test_last_scan_group_whose_copy_was_removed_is_not_a_change(app_and_db):
    """Removing the only extra copy hides the group as stale; a rescan would
    not show it either, so it is no reason to rescan."""
    app, db = app_and_db
    fid = workspace_folders.add_folder(db, "/tmp/duplastscangone")
    _keep, extra = _seed_pair(db, "HGONE", fid)
    client = app.test_client()
    _scan_and_restore(client)

    catalog_deletion.delete_photos(db, [extra])

    result = client.get("/api/duplicates/last-scan").get_json()["result"]
    assert result["stale_group_count"] == 1
    assert result["new_group_count"] == 0
    assert result["changed_group_count"] == 0


def test_last_scan_keeps_group_with_a_current_extra_copy_left(app_and_db):
    """Deleting one of two extra copies leaves a group that still applies."""
    app, db = app_and_db
    fid = workspace_folders.add_folder(db, "/tmp/duplastscanpartial")
    keep, extra1 = _seed_pair(db, "HTRIO", fid, name_a="t.jpg", name_b="t (2).jpg")
    extra2 = photo_ingest.add_photo(
        db, folder_id=fid, filename="t (3).jpg", extension=".jpg",
        file_size=1000, file_mtime=300.0, file_hash="HTRIO",
    )
    db.conn.execute("UPDATE photos SET flag='none' WHERE file_hash='HTRIO'")
    db.conn.commit()

    client = app.test_client()
    job_id = client.post("/api/duplicates/scan").get_json()["job_id"]
    wait_for_job_via_client(client, job_id, wait_for_history=True)
    proposal = client.get("/api/duplicates/last-scan").get_json()["result"]["proposals"][0]
    assert proposal["winner"]["id"] == keep
    gone = proposal["losers"][0]["id"]
    left = ({extra1, extra2} - {gone}).pop()

    catalog_deletion.delete_photos(db, [gone])

    result = client.get("/api/duplicates/last-scan").get_json()["result"]
    assert result["stale_group_count"] == 0
    assert [l["id"] for l in result["proposals"][0]["losers"]] == [left]
    assert result["loser_count"] == 1


def test_bulk_resolve_endpoint_resolves_by_folder(app_and_db, tmp_path):
    """POST /api/duplicates/bulk-resolve forces winners by keep_folder for
    every supplied hash and returns a summary."""
    app, db = app_and_db
    a_dir = tmp_path / "dupbulka"
    b_dir = tmp_path / "dupbulkb"
    a_dir.mkdir()
    b_dir.mkdir()
    a_fid = workspace_folders.add_folder(db, str(a_dir))
    b_fid = workspace_folders.add_folder(db, str(b_dir))
    # Seed three groups with one file in each folder. Real on-disk files so
    # the existence guard in bulk_resolve_by_folder is satisfied.
    pairs = []
    for h, name in [("HBA1", "owl.jpg"), ("HBA2", "hawk.jpg"), ("HBA3", "finch.jpg")]:
        (a_dir / name).write_bytes(b"x")
        (b_dir / name).write_bytes(b"x")
        p_a = photo_ingest.add_photo(db, folder_id=a_fid, filename=name, extension=".jpg",
                           file_size=1000, file_mtime=100.0, file_hash=h)
        p_b = photo_ingest.add_photo(db, folder_id=b_fid, filename=name, extension=".jpg",
                           file_size=1000, file_mtime=100.0, file_hash=h)
        db.conn.execute("UPDATE photos SET flag='none' WHERE file_hash=?", (h,))
        pairs.append((h, p_a, p_b))
    db.conn.commit()

    resp = app.test_client().post("/api/duplicates/bulk-resolve", json={
        "file_hashes": ["HBA1", "HBA2", "HBA3"],
        "keep_folder": str(b_dir),
    })
    assert resp.status_code == 200
    body = resp.get_json()
    assert body["ok"] is True
    assert body["resolved_count"] == 3
    assert body["skipped"] == []
    # All /b photos kept; all /a photos rejected.
    for h, p_a, p_b in pairs:
        flags = {
            r["id"]: r["flag"]
            for r in db.conn.execute(
                "SELECT id, flag FROM photos WHERE id IN (?, ?)", (p_a, p_b)
            ).fetchall()
        }
        assert flags == {p_a: "rejected", p_b: "none"}, f"hash {h}"
    # Loser ids surfaced so the UI can pipe them to delete-loser-files.
    surfaced_loser_ids = sorted(
        lid for r in body["resolved"] for lid in r["loser_ids"]
    )
    assert surfaced_loser_ids == sorted(p_a for _, p_a, _ in pairs)


def test_bulk_resolve_endpoint_skips_hash_with_no_candidate_in_folder(app_and_db, tmp_path):
    """A hash whose candidates all live outside keep_folder is reported in
    skipped, not as a fatal error — the rest of the batch still resolves."""
    app, db = app_and_db
    a_dir = tmp_path / "dupbulkskipa"
    b_dir = tmp_path / "dupbulkskipb"
    c_dir = tmp_path / "dupbulkskipc"
    for d in (a_dir, b_dir, c_dir):
        d.mkdir()
    a_fid = workspace_folders.add_folder(db, str(a_dir))
    b_fid = workspace_folders.add_folder(db, str(b_dir))
    c_fid = workspace_folders.add_folder(db, str(c_dir))
    folder_by_id = {a_fid: a_dir, b_fid: b_dir, c_fid: c_dir}
    # Distinct filenames per group so the UNIQUE(folder_id, filename) on
    # photos doesn't collide when both groups share folder /b.
    for h, fids, name in [("OK", (a_fid, b_fid), "ok.jpg"),
                          ("SKIP", (b_fid, c_fid), "skip.jpg")]:
        for fid in fids:
            (folder_by_id[fid] / name).write_bytes(b"x")
            photo_ingest.add_photo(db, folder_id=fid, filename=name, extension=".jpg",
                         file_size=1000, file_mtime=100.0, file_hash=h)
        db.conn.execute("UPDATE photos SET flag='none' WHERE file_hash=?", (h,))
    db.conn.commit()

    resp = app.test_client().post("/api/duplicates/bulk-resolve", json={
        "file_hashes": ["OK", "SKIP"],
        "keep_folder": str(a_dir),
    })
    assert resp.status_code == 200
    body = resp.get_json()
    assert body["resolved_count"] == 1
    assert body["resolved"][0]["file_hash"] == "OK"
    assert body["skipped"] == [
        {"file_hash": "SKIP", "reason": "no candidate in keep_folder"}
    ]


def test_bulk_resolve_endpoint_validates_inputs(app_and_db):
    app, _db = app_and_db
    client = app.test_client()
    # Missing body
    assert client.post("/api/duplicates/bulk-resolve").status_code == 400
    # Missing file_hashes
    assert client.post("/api/duplicates/bulk-resolve",
                       json={"keep_folder": "/x"}).status_code == 400
    # Empty file_hashes
    assert client.post("/api/duplicates/bulk-resolve",
                       json={"file_hashes": [], "keep_folder": "/x"}
                       ).status_code == 400
    # Missing keep_folder
    assert client.post("/api/duplicates/bulk-resolve",
                       json={"file_hashes": ["H"]}).status_code == 400
    # Bad type for keep_folder
    assert client.post("/api/duplicates/bulk-resolve",
                       json={"file_hashes": ["H"], "keep_folder": 123}
                       ).status_code == 400
    # Bad entry in file_hashes
    assert client.post("/api/duplicates/bulk-resolve",
                       json={"file_hashes": [123], "keep_folder": "/x"}
                       ).status_code == 400


def test_last_scan_ignores_failed_jobs(app_and_db):
    """A failed scan in history must not be served as the 'last' result."""
    app, db = app_and_db
    # Insert a synthetic 'failed' duplicate-scan row directly into history.
    db.conn.execute(
        """INSERT INTO job_history
              (id, type, status, started_at, finished_at, duration, result)
           VALUES (?, 'duplicate-scan', 'failed', ?, ?, 0.0, NULL)""",
        ("duplicate-scan-failed-1", "2026-01-01T00:00:00", "2026-01-01T00:00:01"),
    )
    db.conn.commit()

    body = app.test_client().get("/api/duplicates/last-scan").get_json()
    assert body == {"found": False}


def test_keep_endpoint_switches_the_kept_copy(app_and_db, tmp_path):
    """"Keep this copy instead" promotes the rejected copy; the catalog
    cleanup view and the trash endpoint follow the new choice."""
    app, db = app_and_db
    kept, rejected, _kept_path, _rejected_path = _seed_pair_with_real_files(
        db, tmp_path, "HKEEPAPI",
    )
    client = app.test_client()

    resp = client.post("/api/duplicates/keep", json={"photo_id": rejected})

    assert resp.status_code == 200
    body = resp.get_json()
    assert body["ok"] is True
    assert body["winner_id"] == rejected
    assert body["loser_ids"] == [kept]
    proposal, = client.get("/api/duplicates/cleanup").get_json()["proposals"]
    assert proposal["winner"]["id"] == rejected
    assert [l["id"] for l in proposal["losers"]] == [kept]
    # The chosen copy is no longer a rejected extra, so it can't be trashed.
    result = client.post(
        "/api/duplicates/delete-loser-files", json={"photo_ids": [rejected]},
    ).get_json()
    assert result["trashed"] == 0


def test_keep_endpoint_refuses_copy_missing_on_disk(app_and_db, tmp_path):
    app, db = app_and_db
    kept, rejected, _kept_path, rejected_path = _seed_pair_with_real_files(
        db, tmp_path, "HKEEPMISSING",
    )
    os.remove(rejected_path)

    resp = app.test_client().post("/api/duplicates/keep", json={"photo_id": rejected})

    assert resp.status_code == 409
    body = resp.get_json()
    assert body["error"] == "missing on disk"
    assert "missing on disk" in body["message"]
    flag = db.conn.execute(
        "SELECT flag FROM photos WHERE id=?", (kept,),
    ).fetchone()["flag"]
    assert flag != "rejected"


def test_keep_endpoint_validates_input(app_and_db):
    app, _db = app_and_db
    client = app.test_client()
    for body in (None, {}, {"photo_id": "1"}, {"photo_id": True}):
        resp = client.post("/api/duplicates/keep", json=body)
        assert resp.status_code == 400
    resp = client.post("/api/duplicates/keep", json={"photo_id": 999999})
    assert resp.status_code == 404


def test_keep_endpoint_waits_out_a_cleanup_in_progress(app_and_db, tmp_path, monkeypatch, fake_trash):
    """A copy cleanup has already chosen to trash can't be promoted to the
    kept one while that cleanup is still moving it to Trash."""
    import threading

    import web.duplicates as duplicates_web
    from testing.waits import synchronization_timeout

    app, db = app_and_db
    kept, rejected, _kept_path, rejected_path = _seed_pair_with_real_files(
        db, tmp_path, "HKEEPRACE",
    )
    trashing = threading.Event()
    release = threading.Event()

    def slow_trash(paths, progress_callback=None, already_missing_out=None,
                   network_roots=None):
        trashing.set()
        assert release.wait(synchronization_timeout())
        for path in paths:
            os.remove(path)
        return len(paths), set(paths), []

    fake_trash.handle_trash(slow_trash)
    monkeypatch.setattr(duplicates_web, "KEEP_CLEANUP_WAIT_SECS", 0.05)
    cleanup = {}

    def run_cleanup():
        cleanup["resp"] = app.test_client().post(
            "/api/duplicates/delete-loser-files", json={"photo_ids": [rejected]},
        )

    worker = threading.Thread(target=run_cleanup)
    worker.start()
    try:
        assert trashing.wait(synchronization_timeout())
        resp = app.test_client().post("/api/duplicates/keep", json={"photo_id": rejected})
        assert resp.status_code == 409
        assert resp.get_json()["error"] == "cleanup in progress"
    finally:
        release.set()
        worker.join(synchronization_timeout())
    assert cleanup["resp"].get_json()["trashed"] == 1
    # The trashed copy is gone, and the other copy is still the kept one.
    assert db.photos.get(rejected) is None
    assert not os.path.exists(rejected_path)
    flag = db.conn.execute("SELECT flag FROM photos WHERE id=?", (kept,)).fetchone()["flag"]
    assert flag != "rejected"


def test_last_scan_shows_live_rating_after_a_switch(app_and_db, tmp_path):
    """Keeping the other copy merges the old keeper's rating onto it; a
    restored scan shows that rating, not the one the scan stored."""
    app, db = app_and_db
    kept, rejected, _kp, _rp = _seed_pair_with_real_files(db, tmp_path, "HKEEPRATING")
    db.conn.execute("UPDATE photos SET rating = 4 WHERE id = ?", (kept,))
    db.conn.commit()
    client = app.test_client()
    _scan_and_restore(client)

    assert client.post("/api/duplicates/keep", json={"photo_id": rejected}).status_code == 200

    result = client.get("/api/duplicates/last-scan").get_json()["result"]
    (proposal,) = result["proposals"]
    assert proposal["winner"]["id"] == rejected
    assert proposal["winner"]["rating"] == 4
    assert result["changed_group_count"] == 0
