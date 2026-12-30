"""Library choices must agree with the existing species ranking and history."""

import pytest
from services import species_choices
from test_edits_api import _active_transfer


@pytest.fixture
def library(app_and_db):
    app, db = app_and_db
    with db.transaction():
        db.conn.execute("DELETE FROM photo_keywords")
        db.conn.execute("INSERT INTO taxa(id,inat_id,name,rank) VALUES(901,801,'Red Finch','species')")
        db.conn.execute("INSERT INTO keywords(id,name,type,taxon_id) VALUES(701,'Finch','taxonomy',901)")
        db.conn.executemany("INSERT INTO photo_keywords(photo_id,keyword_id) VALUES (?,701)", [(1,), (2,), (3,)])
        db.conn.execute("UPDATE photos SET rating=CASE WHEN id=1 THEN 5 ELSE 1 END, flag='none'")
    return app.test_client(), db, {"view": {"version": 1, "catalog": db.library.catalog(), "source": {"kind": "library"}}}


def resolve(client, scope, **opts):
    response = client.post("/api/library/resolve", json={**scope, **opts})
    assert response.status_code == 200, response.json
    return response.json


def request_for(client, scope, pid, action, target="library"):
    entry = resolve(client, scope, photo_id=pid)["highlights"][0]
    return dict(scope, photo_id=pid, species=entry["species"], action=action,
                revision_seen=entry["revision"], target=target)


def change(client, scope, pid, action, target="library"):
    body = request_for(client, scope, pid, action, target)
    result = client.post("/api/library/species-highlights", json=body)
    assert result.status_code == 200, result.json
    return result.json[target]["ids"]


def test_library_highlights_change_during_a_transfer(library):
    client, db, scope = library
    with _active_transfer(client.application, db):
        assert change(client, scope, 2, "add") == [2]
        assert change(client, scope, 1, "best") == [1, 2]
        assert client.post("/api/undo").status_code == 200
    assert resolve(client, scope, photo_id=2)["highlights"][0]["library"]["ids"] == [2]


def test_library_order_covers_and_undo(library):
    client, db, scope = library
    assert resolve(client, scope, tool="highlights")["groups"][0]["id"] == 1
    assert change(client, scope, 2, "add") == [2]
    assert change(client, scope, 1, "add") == [2, 1]
    assert change(client, scope, 3, "best") == [3, 2, 1]
    for tool in ("highlights", "life-list"):
        group = resolve(client, scope, tool=tool)["groups"][0]
        assert (group["id"], group["highlight_count"], group["label"]) == (3, 3, "Red Finch")
    assert change(client, scope, 2, "up") == [2, 3, 1]
    assert change(client, scope, 2, "down") == [3, 2, 1]
    assert change(client, scope, 3, "remove") == [2, 1]
    assert client.post("/api/undo").status_code == 200
    assert species_choices.ranked_in_scope(db, "Finch") == [3, 2, 1]
    assert client.post("/api/redo").status_code == 200
    assert resolve(client, scope, tool="highlights")["groups"][0]["id"] == 2


def test_same_named_unlinked_keywords_keep_their_own_covers(library):
    client, db, scope = library
    with db.transaction():
        db.conn.execute("DELETE FROM photo_keywords")
        db.conn.executemany("INSERT INTO keywords(id,name,type) VALUES(?,?,'general')",
                            [(721, "Europe"), (722, "America")])
        db.conn.executemany("INSERT INTO keywords(id,name,type,parent_id) VALUES(?,'Robin','taxonomy',?)",
                            [(711, 721), (712, 722)])
        db.conn.executemany("INSERT INTO photo_keywords(photo_id,keyword_id) VALUES (?,?)",
                            [(1, 711), (2, 712), (3, 712)])
    groups = {g["identity"]: g for g in resolve(client, scope, tool="highlights")["groups"]}
    assert groups["keyword:711"]["id"] == 1
    assert groups["keyword:712"]["id"] in (2, 3)
    assert groups["keyword:711"]["highlight_count"] == groups["keyword:712"]["highlight_count"] == 0


def test_view_considers_only_its_own_highlights(library):
    client, db, scope = library
    for pid in (1, 2, 3):
        change(client, scope, pid, "add")
    subset = {"view": {**scope["view"], "rules": [{"field": "photo_ids", "value": [2, 3]}]}}
    assert change(client, subset, 3, "best", "view") == [3, 2]
    assert species_choices.ranked_in_scope(db, "Finch") == [1, 3, 2]
    assert resolve(client, subset, tool="highlights")["groups"][0]["id"] == 3
    assert change(client, subset, 3, "best") == [3, 1, 2]
    assert resolve(client, scope, tool="life-list")["groups"][0]["id"] == 3


def test_no_stale_or_out_of_scope_changes(library):
    client, db, scope = library
    change(client, scope, 1, "add")
    change(client, scope, 2, "add")
    pending = request_for(client, scope, 1, "down")
    change(client, scope, 3, "best")
    assert client.post("/api/library/species-highlights", json=pending).status_code == 400
    fresh = request_for(client, scope, 1, "up")
    hidden = {**scope["view"], "rules": [{"field": "photo_ids", "value": [2, 3]}]}
    for patch in ({"species": "Sparrow"}, {"view": hidden}, {"action": "clear"}, {"photo_id": True}):
        assert client.post("/api/library/species-highlights", json={**fresh, **patch}).status_code == 400
    with db.transaction():
        db.conn.execute("UPDATE photos SET flag='rejected' WHERE id=1")
    assert resolve(client, scope, photo_id=1)["highlights"] == []
    assert client.post("/api/library/species-highlights", json=fresh).status_code == 400
    assert species_choices.ranked_in_scope(db, "Finch") == [3, 2]


def test_snapshot_keeps_its_own_comparisons_and_checks_revision(library):
    client, db, scope = library
    for pid in (1, 2, 3):
        change(client, scope, pid, "add")
    view = {**scope["view"], "rules": [{"field": "photo_ids", "value": [2, 3]}]}
    saved = client.post("/api/library/views", json={
        "action": "snapshot", "catalog": db.library.catalog(), "view": view, "name": "Trip",
    }).json
    ref = {"saved_id": saved["id"], "revision": saved["revision"], "catalog": db.library.catalog()}
    assert change(client, ref, 3, "best", "view") == [3, 2]
    assert resolve(client, ref, tool="highlights")["groups"][0]["id"] == 3
    pending = request_for(client, ref, 3, "best")
    assert client.post("/api/library/views", json={**ref, "action": "rename", "name": "Birds"}).status_code == 200
    assert client.post("/api/library/species-highlights", json=pending).status_code == 400
    assert species_choices.ranked_in_scope(db, "Finch") == [1, 3, 2]


def test_offline_and_unconfirmed_photos_cannot_be_chosen(library):
    client, db, scope = library
    pending = request_for(client, scope, 1, "best")
    with db.transaction():
        db.conn.execute("DELETE FROM photo_keywords WHERE photo_id=1")
    assert resolve(client, scope, photo_id=1)["highlights"] == []
    assert client.post("/api/library/species-highlights", json=pending).status_code == 400
    pending = request_for(client, scope, 2, "best")
    with db.transaction():
        db.conn.execute("UPDATE folders SET status='missing'")
    detail = resolve(client, scope, photo_id=2)
    assert detail["status"] == "missing"
    assert detail["highlights"] == []
    assert client.post("/api/library/species-highlights", json=pending).status_code == 400
    assert not db.species_curation.get_highlights("Finch")


def test_publishing_uses_the_chosen_frame_and_saved_crop(library, tmp_path):
    import json

    from PIL import Image
    from wait import wait_for_job_via_client

    client, db, scope = library
    with db.transaction():
        for folder_id, in db.conn.execute("SELECT id FROM folders").fetchall():
            folder = tmp_path / str(folder_id)
            folder.mkdir()
            db.conn.execute("UPDATE folders SET path=? WHERE id=?", (str(folder), folder_id))
        for folder_id, filename in db.conn.execute("SELECT folder_id, filename FROM photos"):
            Image.new("RGB", (1200, 800), (40, 80, 150)).save(tmp_path / str(folder_id) / filename)
        db.conn.execute("UPDATE photos SET width=1200, height=800, quality_score=0.8")
    assert change(client, scope, 1, "best") == [1]
    recipe = {"crop": {"x": 0.25, "y": 0, "w": 0.5, "h": 1}}
    assert client.put("/api/photos/2/edit-recipe", json={"recipe": recipe}).status_code == 200
    assert change(client, scope, 2, "best") == [2, 1]
    dest = tmp_path / "published"
    response = client.post("/api/jobs/publish-site", json={
        "destination": str(dest), "max_size": 800, "include_highlights": True,
    })
    job = wait_for_job_via_client(client, response.json["job_id"])
    assert job["status"] == "completed" and not job["result"]["errors"], job
    life = json.loads((dest / "data/life-list.json").read_text())
    highlights = json.loads((dest / "data/highlights.json").read_text())
    best = life["species"][0]["best"]
    assert best["id"] == highlights["buckets"][0]["photos"][0]["id"] == 2
    with Image.open(dest / best["image"]) as image:
        assert image.size == (600, 800)


def test_grid_badges_use_the_whole_species_ranking_and_only_count_copies(library):
    client, db, scope = library
    change(client, scope, 1, "add")
    change(client, scope, 2, "best")
    with db.transaction():
        db.photo_versions.create(1, {})
        db.photo_versions.create(1, {}, kind="snapshot")
        db.inat.record_submission(1, 42, "https://example.test/observations/42")
        db.photo_review.set_wildlife_excluded(3, True)

    def card(pid):
        return resolve(client, scope, size=1, anchor=pid)["photos"][0]

    one = card(1)
    assert one["virtual_copy_count"] == 1
    assert one["inat_submitted"]
    assert not one.get("is_species_representative")
    assert card(2)["is_species_representative"]
    assert card(3)["wildlife_excluded"]
