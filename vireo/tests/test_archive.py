"""Reviewed archive plans use disposable catalog and filesystem fixtures."""

import pytest
from services import photo_ingest, workspace_folders
from wait import wait_for_job_via_client


@pytest.fixture
def archive(app_and_db, tmp_path):
    app, db = app_and_db
    src = tmp_path / "source"
    src.mkdir()
    folder = workspace_folders.add_folder(db, str(src), name=src.name)
    (src / "bird.NEF").write_bytes(b"raw")
    (src / "bird.xmp").write_bytes(b"metadata")
    pid = photo_ingest.add_photo(db, folder_id=folder, filename="bird.NEF", extension=".nef",
                                 file_size=3, file_mtime=1, timestamp="2026-03-01T11:59:00")
    dest = tmp_path / "archive"
    client = app.test_client()
    client.archive_photo_id = pid
    return client, db, src, dest, pid


def launch(client, endpoint, body, success=True):
    resp = client.post("/api/archive/" + endpoint, json=body)
    assert resp.status_code == 200, resp.get_json()
    job = wait_for_job_via_client(client, resp.get_json()["job_id"])
    assert job["status"] == ("completed" if success else "failed"), job.get("errors")
    return job["result"]


def plan(client, dest, **extra):
    data = launch(client, "analyze", {"scope": "selection", "photos": [client.archive_photo_id], "destination": str(dest),
                                     "template": "%Y/%Y-%m-%d", **extra})
    return client.get("/api/archive/plans/" + data["plan_id"]).get_json()


def apply(client, review, success=True):
    return launch(client, "run", {"plan_id": review["plan"]["id"],
                                  "count": review["plan"]["summary"]["counts"]["ready"]}, success)


def test_archive_search_matches_path_words(archive):
    client, _, _, dest, pid = archive
    review = plan(client, dest)
    path = "/api/archive/plans/" + review["plan"]["id"]
    assert [r["id"] for r in client.get(path, query_string={"search": "NEF 2026-03"}).json["rows"]] == [pid]
    assert client.get(path, query_string={"search": "bird nonexistent"}).json["rows"] == []


def test_archive_review_run_and_reverse(archive):
    client, db, src, dest, pid = archive
    (src / "bird.NEF.xmp").write_bytes(b"darktable")
    (src / "bird.acr").write_bytes(b"settings")
    (src / "developed").mkdir()
    (src / "developed/bird.jpg").write_bytes(b"render")
    review = plan(client, dest)
    target = dest / "2026/2026-03-01"
    assert review["plan"]["summary"]["counts"] == {"ready": 1}
    assert len(review["rows"][0]["files"]) == 4
    assert not dest.exists()
    assert apply(client, review)["moved"] == 1
    assert not (src / "bird.NEF").exists()
    assert (target / "bird.NEF").read_bytes() == b"raw"
    assert not (target / "developed").exists()
    assert (src / "developed/bird.jpg").read_bytes() == b"render"
    assert db.photo_visibility.visible_photo_ids([pid]) == [pid]
    assert plan(client, dest)["plan"]["summary"]["counts"] == {"unchanged": 1}
    assert client.post("/api/archive/run", json={"plan_id": review["plan"]["id"], "count": 1}).status_code == 409
    back = plan(client, dest, parent=review["plan"]["id"], reverse=True)
    assert apply(client, back)["moved"] == 1
    assert (src / "bird.NEF.xmp").read_bytes() == b"darktable"
    assert (src / "bird.acr").read_bytes() == b"settings"
    assert (src / "developed/bird.jpg").read_bytes() == b"render"


def test_archive_renames_group_and_skips_duplicate(archive):
    client, db, src, dest, pid = archive
    (src / "bird.JPG").write_bytes(b"jpeg")
    (src / "bird.jpg_acr").write_bytes(b"acr")
    db.conn.execute("UPDATE photos SET companion_path='bird.JPG' WHERE id=?", (pid,))
    db.commit()
    target = dest / "2026/2026-03-01"
    target.mkdir(parents=True)
    (target / "bird.NEF").write_bytes(b"raw")
    assert plan(client, dest)["rows"][0]["status"] == "identical"
    (target / "bird.NEF").write_bytes(b"new")
    assert plan(client, dest)["rows"][0]["status"] == "conflict"
    review = plan(client, dest, rename=True)
    assert apply(client, review)["moved"] == 1
    assert (target / "bird.NEF").read_bytes() == b"new"
    assert (target / "bird-2.NEF").read_bytes() == b"raw"
    assert (target / "bird-2.xmp").read_bytes() == b"metadata"
    assert (target / "bird-2.JPG").read_bytes() == b"jpeg"
    assert (target / "bird-2.jpg_acr").read_bytes() == b"acr"
    assert db.photos.get_by_ids([pid])[pid]["companion_path"] == "bird-2.JPG"
    back = plan(client, dest, parent=review["plan"]["id"], reverse=True)
    assert apply(client, back)["moved"] == 1
    assert (src / "bird.JPG").read_bytes() == b"jpeg"


@pytest.mark.parametrize("change", ["sidecar", "collision", "extra", "date"])
def test_changed_archive_refuses_before_copy(archive, change):
    client, db, src, dest, pid = archive
    review = plan(client, dest)
    if change == "sidecar":
        (src / "bird.xmp").write_bytes(b"edited")
    elif change == "collision":
        (dest / "2026/2026-03-01").mkdir(parents=True)
        (dest / "2026/2026-03-01/bird.acr").write_bytes(b"other")
    elif change == "extra":
        (src / "bird.NEF.xmp").write_bytes(b"new")
    else:
        db.conn.execute("UPDATE photos SET timestamp='2025-01-01' WHERE id=?", (pid,))
        db.commit()
    apply(client, review, success=False)
    assert (src / "bird.NEF").is_file()
    assert not (dest / "2026/2026-03-01/bird.NEF").exists()


def test_missing_dates_and_locations_need_review(archive):
    client, db, src, dest, pid = archive
    db.conn.execute("UPDATE photos SET timestamp=NULL WHERE id=?", (pid,))
    db.commit()
    assert plan(client, dest)["rows"][0]["status"] == "date"
    assert plan(client, dest, use_modified=True)["rows"][0]["status"] == "ready"
    assert plan(client, dest, template="{country}/{place}")["rows"][0]["status"] == "location"
    (src / "bird.dop").write_text("unknown")
    assert plan(client, dest, use_modified=True)["rows"][0]["status"] == "review"
    (src / "bird.NEF").unlink()
    assert plan(client, dest)["rows"][0]["status"] == "missing"


def test_quick_move_counts_only_changes(archive):
    client, db, src, _, pid = archive
    fid = db.folders.id_by_path(str(src))
    db.commit()
    body = {"folder_id": fid, "destination": str(src.parent), "folder_template": "source", "mode": "preview"}
    response = client.post("/api/move-folder/preflight", json=body).get_json()
    assert response["already_in_place"] == 1
    assert "workspaces" not in response
    body["folder_template"] = "%Y"
    response = client.post("/api/move-folder/preflight", json=body).get_json()
    assert response["already_in_place"] == 0
    assert "workspaces" not in response


def test_folder_scope_geo_and_visibility(archive):
    from services.keyword_tagging import tag_photo

    client, db, src, dest, pid = archive
    fid = db.folders.id_by_path(str(src))
    continent = db.keywords.add("South America", kw_type="location")
    country = db.keywords.add("Brazil", parent_id=continent, kw_type="location")
    place = db.keywords.add("Pantanal", parent_id=country, kw_type="location")
    tag_photo(db, pid, place)
    db.commit()
    review = plan(client, dest, scope="folders", folders=[fid, fid],
                  template="{continent}/{country}/%Y/{place}", country_level=2)
    assert review["total"] == 1
    assert "affected" not in review["plan"]["summary"]
    target = dest / "South America/Brazil/2026/Pantanal/bird.NEF"
    assert review["rows"][0]["target"] == str(target)
    assert apply(client, review)["moved"] == 1
    assert target.read_bytes() == b"raw"
    assert db.library.contains(pid)
    assert db.archive_plans.get(review["plan"]["id"])


def test_failed_second_photo_can_resume_without_replaying_first(archive, monkeypatch):
    import move.archive_run as run

    client, db, src, dest, pid = archive
    fid = db.folders.id_by_path(str(src))
    (src / "owl.NEF").write_bytes(b"second")
    photo_ingest.add_photo(db, folder_id=fid, filename="owl.NEF", extension=".nef",
                           file_size=6, file_mtime=1, timestamp="2026-03-02T12:45:00")
    db.commit()
    review = plan(client, dest, scope="folders", folders=[fid])
    original = run._copy_and_verify
    with monkeypatch.context() as patch:
        patch.setattr(run, "_copy_and_verify", lambda a, b: False if a.endswith("owl.NEF") else original(a, b))
        apply(client, review, success=False)
    assert (src / "owl.NEF").is_file() and not (src / "bird.NEF").exists()
    resumed = plan(client, dest, parent=review["plan"]["id"])
    assert resumed["total"] == 1
    assert apply(client, resumed)["moved"] == 1
    assert (dest / "2026/2026-03-02/owl.NEF").read_bytes() == b"second"


def test_review_blocks_changed_reverse_and_ignores_client_paths(archive):
    client, db, src, dest, pid = archive
    review = plan(client, dest)
    client_path = src / "unapproved"
    launch(client, "run", {"plan_id": review["plan"]["id"], "count": 1, "destination": str(client_path)})
    assert not client_path.exists()
    target = dest / "2026/2026-03-01"
    (target / "bird.xmp").write_bytes(b"changed")
    back = plan(client, dest, parent=review["plan"]["id"], reverse=True)
    assert back["rows"][0]["status"] == "review"
    assert not (src / "bird.NEF").exists()


@pytest.mark.parametrize("layout", ["../bad", "/bad", "{unknown}/%Y", "%Y//%m", "%n", "C:\\bad"])
def test_archive_rejects_invalid_layouts(archive, layout):
    client, db, src, dest, pid = archive
    resp = client.post("/api/archive/analyze", json={"scope": "workspace", "destination": str(dest),
                                                      "template": layout})
    assert resp.status_code == 400
    assert not dest.exists()


def test_archive_catalog_requires_explicit_confirmation(archive):
    client, db, src, dest, pid = archive
    review = plan(client, dest, scope="catalog")
    assert review["plan"]["summary"]["total"] > 1
    resp = client.post("/api/archive/run", json={"plan_id": review["plan"]["id"], "count": 1})
    assert resp.status_code == 409
    assert not dest.exists()


def test_exclusions_create_a_smaller_review_without_changing_the_original(archive):
    client, db, src, dest, pid = archive
    fid = db.folders.id_by_path(str(src))
    (src / "owl.NEF").write_bytes(b"second")
    owl = photo_ingest.add_photo(db, folder_id=fid, filename="owl.NEF", extension=".nef",
                                 file_size=6, file_mtime=1, timestamp="2026-03-02T12:45:00")
    db.commit()
    both = plan(client, dest, scope="folders", folders=[fid])
    smaller = plan(client, dest, parent=both["plan"]["id"], exclude=[owl])
    assert [row["id"] for row in smaller["rows"]] == [pid]
    assert db.archive_plans.get(both["plan"]["id"])["summary"]["total"] == 2
    assert apply(client, smaller)["moved"] == 1
    assert (src / "owl.NEF").read_bytes() == b"second"


def test_reverse_never_recreates_a_disconnected_original_directory(archive):
    client, db, src, dest, pid = archive
    review = plan(client, dest)
    assert apply(client, review)["moved"] == 1
    src.rename(src.with_name("disconnected"))
    back = plan(client, dest, parent=review["plan"]["id"], reverse=True)
    assert back["rows"][0]["status"] == "review"
    assert "Reconnect" in back["rows"][0]["detail"]
    assert not src.exists()


def test_archive_does_not_expand_access_through_an_existing_destination(archive):
    client, db, src, dest, pid = archive
    target = dest / "2026/2026-03-01"
    target.mkdir(parents=True)
    folder = workspace_folders.add_folder(db, str(target), name=target.name, link_to_workspace=False)
    hidden = photo_ingest.add_photo(db, folder, "hidden.jpg", ".jpg", 4, 1)
    db.commit()
    assert not db.library.contains(hidden)
    review = plan(client, dest)
    assert review["total"] == 1
    assert not db.library.contains(hidden)
    assert (src / "bird.NEF").exists()
    assert apply(client, review)["moved"] == 1
    assert (target / "bird.NEF").read_bytes() == b"raw"
    assert db.library.contains(pid)
    assert not db.library.contains(hidden)


def test_archive_rechecks_pre_upgrade_plans_with_separate_permissions(archive):
    import json

    client, db, src, dest, _ = archive
    review = plan(client, dest)
    saved = review["plan"]
    saved["summary"]["affected"] = [{"id": 2, "name": "Old selection", "photo_count": 1}]
    with db.transaction():
        db.conn.execute("UPDATE archive_plans SET summary=? WHERE id=?", (json.dumps(saved["summary"]), saved["id"]))
    apply(client, review, success=False)
    assert (src / "bird.NEF").read_bytes() == b"raw"
    assert not (dest / "2026/2026-03-01/bird.NEF").exists()


def _local_copy_at(db, dest, monkeypatch):
    """Treat ``dest`` as the root of an active Work Locally copy."""
    import move.archive_plan as archive_plan

    dest.mkdir(parents=True, exist_ok=True)
    local = workspace_folders.add_folder(db, str(dest), name=dest.name)
    db.commit()
    monkeypatch.setattr(archive_plan, "local_root_for_folder",
                        lambda _db, fid: fid if fid == local else None)


def test_archive_refuses_new_folders_inside_a_local_copy(archive, monkeypatch):
    client, db, src, dest, pid = archive
    _local_copy_at(db, dest, monkeypatch)
    review = plan(client, dest)
    assert review["rows"][0]["status"] == "review"
    assert "local working copy" in review["rows"][0]["detail"]
    assert (src / "bird.NEF").is_file()
    assert list(dest.iterdir()) == []


def test_archive_run_refuses_a_destination_that_became_a_local_copy(archive, monkeypatch):
    client, db, src, dest, pid = archive
    dest.mkdir()
    review = plan(client, dest)
    assert review["plan"]["summary"]["counts"] == {"ready": 1}
    _local_copy_at(db, dest, monkeypatch)
    apply(client, review, success=False)
    assert (src / "bird.NEF").read_bytes() == b"raw"
    assert list(dest.iterdir()) == []


def test_archive_collection_rejects_missing_comparison(archive):
    client, db, src, dest, pid = archive
    cid = db.collections.add("Cataloged", '[{"field":"all"}]')
    db.commit()
    review = plan(client, dest, scope="collection", collection=cid)
    assert review["plan"]["summary"]["counts"]["ready"] == 1
    other_plan = "missing"
    url = "/api/archive/plans/" + review["plan"]["id"]
    assert client.get(url).status_code == 200
    assert client.get(url + "?compare=" + other_plan).status_code == 404
