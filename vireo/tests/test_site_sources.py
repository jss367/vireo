"""Website sources must survive view changes, catalog deletion and job replay."""

from pathlib import Path

import pytest
from PIL import Image
from services import keyword_tagging, photo_ingest
from services.catalog_deletion import delete_photos
from test_site_publish import _seed_publish_app
from wait import wait_for_job_via_client


def view(**kw):
    return {"version": 1, "source": {"kind": "library"}, **kw}


@pytest.fixture
def local_site(tmp_path, monkeypatch):
    app, db, meta = _seed_publish_app(tmp_path, monkeypatch)
    try:
        yield app.test_client(), db, meta["photos_dir"], tmp_path / "published"
    finally:
        db.close()


def _complete(client, res):
    assert res.status_code == 200, res.json
    job = wait_for_job_via_client(client, res.json["job_id"])
    assert job["status"] == "completed", job
    return job


def _launch(client, source, dest, *, action="publish-site", allow_block=False):
    url = "/api/jobs/" + action
    body = dict(library_source=source, destination=str(dest))
    preview = client.post(url + "/preflight", json=body)
    if allow_block and preview.status_code in (400, 409):
        return None
    assert preview.status_code == 200, preview.json
    response = client.post(url, json=dict(**body, source_token=preview.json["source_token"]))
    if allow_block and response.status_code in (400, 409):
        return None
    if allow_block:
        assert response.status_code == 200, response.json
        return wait_for_job_via_client(client, response.json["job_id"])
    return _complete(client, response)


def _manual_view(ids, **kw):
    return view(rules=[dict(field="photo_ids", value=ids)], **kw)


def _manifest(dest):
    return (dest / "data" / "life-list.json").read_text()


def test_published_site_follows_the_saved_definition_after_edit(local_site):
    client, db, _, dest = local_site
    catalog = db.library.catalog()
    original = _manual_view([1, 2], catalog=catalog, choices={})
    narrow = _manual_view([1], catalog=catalog, choices={})
    row = client.post(
        "/api/library/views", json=dict(catalog=catalog, action="create", name="Public", view=original)
    ).json
    ref = dict(catalog=catalog, saved_id=row["id"], revision=row["revision"])
    # The Browse handoff includes the expanded view and its saved reference.
    _launch(client, dict(ref, view=original), dest)
    assert "sparrow.jpg" in _manifest(dest)
    updated = client.post("/api/library/views", json=dict(**ref, action="update", view=narrow))
    assert updated.status_code == 200, updated.json
    saved = client.post("/api/library/resolve", json=dict(saved_id=row["id"])).json
    assert saved["total"] == 1
    source = client.get("/api/website/sites").json["sites"][0]["source"]
    preview = client.post("/api/library/resolve", json=source)
    repeat = _launch(client, source, dest, allow_block=True)
    assert preview.json["total"] == 1
    assert repeat and repeat["status"] == "failed" and "fresh folder" in str(repeat)
    fresh = dest.with_name("new-site")
    _launch(client, source, fresh)
    assert "sparrow.jpg" not in _manifest(fresh)


def test_publishing_replay_requires_source_and_fresh_preview(local_site):
    client, db, _, dest = local_site
    source = dict(catalog=db.library.catalog(), view=_manual_view([1]))
    first = _launch(client, source, dest)
    assert "sparrow.jpg" not in _manifest(dest)
    # Same replay pattern as the existing timing test for a workspace publication.
    response = client.post("/api/jobs/publish-site", json=first["config"])
    assert first["config"]["library_source"] == source
    assert response.status_code == 400 and "preview" in response.json["error"]
    legacy = client.post("/api/jobs/publish-site", json={"destination": str(dest)})
    assert legacy.status_code == 400 and "saved site" in legacy.json["error"]
    assert "sparrow.jpg" not in _manifest(dest)


def test_deleted_photo_id_cannot_retarget_a_published_site(local_site):
    client, db, originals, dest = local_site
    with db.transaction():
        keyword = db.keywords.add("New bird", is_species=True)
        keyword_tagging.tag_photo(db, 3, keyword)
    source = dict(catalog=db.library.catalog(), view=_manual_view([3]))
    _launch(client, source, dest)
    assert "mystery.jpg" in _manifest(dest)
    # Deleting the highest ID lets SQLite reuse it on the next insert.
    with db.transaction():
        assert delete_photos(db, [3])["deleted"] == 1
    Image.new("RGB", (100, 100)).save(originals / "private.jpg")
    with db.transaction():
        new = photo_ingest.add_photo(
            db, folder_id=1, filename="private.jpg", extension=".jpg", file_size=50, file_mtime=3
        )
        keyword_tagging.tag_photo(db, new, keyword)
    stored = client.get("/api/website/sites").json["sites"]
    assert stored[0]["source"]["invalidated"]
    assert _launch(client, stored[0]["source"], dest, allow_block=True) is None
    assert _launch(client, source, dest, allow_block=True) is None
    assert "private.jpg" not in _manifest(dest), f"The replacement photo got ID {new}"


def test_site_export_only_excludes_the_generated_child(local_site, tmp_path):
    client, db, _, _ = local_site
    catalog = db.library.catalog()
    parent = tmp_path / "disk"
    originals = parent / "Originals"
    originals.mkdir(parents=True)
    Image.new("RGB", (100, 100)).save(originals / "bird.jpg")

    def preview(path):
        return client.post("/api/library/folders", json=dict(catalog=catalog, action="preview", path=str(path)))

    assert preview(originals).status_code == 200
    job = _launch(client, dict(catalog=catalog, view=view()), parent, action="export-site")
    output = Path(job["result"]["destination"])
    assert output.parent.resolve() == parent.resolve() and output.name.startswith("site-export-")
    assert preview(output).status_code == 400
    response = preview(originals)
    assert response.status_code == 200, response.json


def test_temporary_website_filters_survive_rename_but_require_review_after_rule_change(local_site):
    client, db, _, dest = local_site
    catalog = db.library.catalog()
    row = client.post("/api/library/views", json=dict(catalog=catalog, action="create", name="Birds", view=view())).json
    ref = dict(catalog=catalog, saved_id=row["id"], revision=row["revision"])
    _launch(client, dict(ref, view=_manual_view([1])), dest)
    renamed = client.post("/api/library/views", json=dict(ref, action="rename", name="Wildlife")).json
    profile = client.get("/api/website/sites").json["sites"][0]["source"]
    assert profile["revision"] == renamed["revision"]
    assert client.post("/api/library/resolve", json=profile).json["total"] == 1
    assert (
        client.post(
            "/api/library/views", json=dict(ref, revision=renamed["revision"], action="update", view=_manual_view([2]))
        ).status_code
        == 200
    )
    stale = client.get("/api/website/sites").json["sites"][0]["source"]
    assert client.post("/api/jobs/publish-site/preflight", json=dict(library_source=stale)).status_code == 400


def test_merge_retires_cover_and_keeps_published_links_protected(local_site):
    import json

    from repositories.photo_row_deletion import photo_row_deletion

    client, db, _, dest = local_site
    source = dict(catalog=db.library.catalog(), view=view())
    with db.transaction():
        db.library.save_site(str(dest), json.dumps(source), json.dumps({"cover_id": 3, "published_photos": [1, 3]}), 1)
        with photo_row_deletion(db.conn) as deletion:
            deletion.delete({3: 1})
    profile = client.get("/api/website/sites").json["sites"][0]
    assert profile["source"]["invalidated"]
    assert profile["settings"]["cover_id"] is None
    assert json.loads(db.library.sites()[0]["settings"])["published_photos"] == [1, 3]
    assert _launch(client, source, dest, allow_block=True) is None
