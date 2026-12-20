"""Catalog-wide decisions on individual subjects, separate from detector analysis."""

import sqlite3

import pytest
from detection_id import REVIEWER_FRAME_PREFIX
from services import keyword_tagging, subject_identifications

URL = "/api/photos/3/subject-identifications"
FRAME = "a" * 64
LEFT = {"box": {"x": .1, "y": .25, "w": .3, "h": .5}, "category": "animal",
        "frame_id": FRAME, "confidence": .95}
RIGHT = {**LEFT, "box": {**LEFT["box"], "x": .6}, "confidence": .9}
SPECIES = "European Bee-eater"
OTHER = "Blue-cheeked Bee-eater"


@pytest.fixture
def scene(app_and_db):
    app, db = app_and_db
    db.detections.save(3, [LEFT, RIGHT], "detector")
    db.commit()
    return app.test_client(), db


def read(client):
    response = client.get(URL)
    assert response.status_code == 200, response.data
    return response.get_json()["subjects"]


def form(scene, index, status="confirmed", **fields):
    client, db = scene
    row = read(client)[index]
    target = "observation_id" if row["observation_id"] else "detection_id"
    if status == "confirmed":
        fields.setdefault("species", SPECIES)
    return {"observed_workspace_id": db.require_workspace_id(), "review_version": row["review_version"],
            target: row[target], "status": status, **fields}


def decide(scene, index, status="confirmed", **fields):
    response = scene[0].put(URL, json=form(scene, index, status, **fields))
    assert response.status_code == 200, response.data
    return response.get_json()


def tags(db):
    return {row["name"] for row in db.photo_keywords.get_for_photo(3)}


def pending(db):
    return {tuple(r) for r in db.conn.execute(
        "SELECT change_type, value, workspace_id FROM pending_changes WHERE photo_id=3")}


def test_one_tag_per_species_only_last_confirmation_withdraws_it(scene):
    client, db = scene
    assert all(r["status"] == "unreviewed" for r in read(client))
    assert db.subject_observations.for_photo(3) == []
    first = decide(scene, 0, provenance={"method": "direct_visual", "reviewer": "Jen", "reason": "Clear view"})
    assert first["changed"]
    assert read(client)[0]["details"]["provenance"]["reviewer"] == "Jen"
    assert pending(db) == {("keyword_add", SPECIES, db.require_workspace_id())}
    second = decide(scene, 1)
    assert second["observation_id"] != first["observation_id"]
    assert not decide(scene, 1)["changed"]
    assert len(db.species_provenance.assignments(3)) == 1
    decide(scene, 0, "unknown")
    assert tags(db) == {SPECIES}
    decide(scene, 1, species=OTHER)
    assert tags(db) == {OTHER}
    assert pending(db) == {("keyword_remove", SPECIES, db.require_workspace_id()),
                           ("keyword_add", OTHER, db.require_workspace_id())}
    for _ in range(4):
        assert client.post("/api/undo").status_code == 200
    assert not tags(db)
    assert all(row["status"] == "unreviewed" for row in read(client))
    for _ in range(4):
        assert client.post("/api/redo").status_code == 200
    assert tags(db) == {OTHER}
    assert read(client)[1]["observation_id"] == second["observation_id"]
    assert db.photos.get(3)["rating"] == 5


def test_independent_uncertainty_and_reviewed_unknown(scene):
    client, db = scene
    decide(scene, 0)
    decide(scene, 1, "tentative", candidates=[SPECIES, OTHER], missing_evidence="Side view",
           provenance={"method": "direct_visual", "reason": "Face obscured"})
    rows = read(client)
    assert rows[0]["status"] == "confirmed"
    assert rows[1]["details"]["candidates"] == [SPECIES, OTHER]
    assert rows[1]["details"]["missing_evidence"] == "Side view"
    assert tags(db) == {SPECIES}
    decide(scene, 0, "tentative", candidates=[SPECIES])
    assert not tags(db)
    decide(scene, 1, "unknown")
    assert [r["status"] for r in read(client)] == ["tentative", "unknown"]
    decide(scene, 1, "unreviewed")
    assert read(client)[1]["status"] == "unreviewed"
    assert client.post("/api/undo").status_code == 200
    assert read(client)[1]["status"] == "unknown"


@pytest.mark.parametrize("source", [None, "manual", "accept"])
def test_existing_keyword_evidence_preserved(scene, source):
    client, db = scene
    kid = db.keywords.add(SPECIES, is_species=True)
    keyword_tagging.tag_photo(db, 3, kid, source=source, provenance={"method": "imported_unknown"})
    db.commit()
    prior = db.species_provenance.state(3, kid)
    decide(scene, 0)
    decide(scene, 0, "unknown")
    assert db.species_provenance.state(3, kid) == prior
    assert not pending(db)
    assert client.post("/api/undo").status_code == 200
    assert client.post("/api/undo").status_code == 200
    assert db.species_provenance.state(3, kid) == prior


def test_later_manual_tag_is_independent_and_generic_removal_is_guarded(scene):
    client, db = scene
    decide(scene, 0)
    kid = read(client)[0]["keyword_id"]
    assert client.delete(f"/api/photos/3/keywords/{kid}").status_code == 409
    assert tags(db) == {SPECIES}
    keyword_tagging.tag_photo(db, 3, kid)
    db.commit()
    decide(scene, 0, "unknown")
    assert tags(db) == {SPECIES}


def test_keyword_merge_preserves_independent_tags_only_on_the_photos_that_had_them(scene):
    client, db = scene
    decide(scene, 0)
    destination = read(client)[0]["keyword_id"]
    db.detections.save(2, [LEFT], "detector")
    db.commit()
    other, = subject_identifications.subjects(db, 2)
    subject_identifications.decide(db, 2, {
        "observed_workspace_id": db.require_workspace_id(), "detection_id": other["detection_id"],
        "review_version": other["review_version"], "status": "confirmed", "species": SPECIES,
    })

    source = db.keywords.add("Bee-eater", is_species=True)
    keyword_tagging.tag_photo(db, 3, source)
    db.keyword_provenance.merge_keyword_into(source, destination)
    db.commit()
    decide(scene, 0, "unknown")
    assert tags(db) == {SPECIES}
    assert ("keyword_remove", SPECIES, db.require_workspace_id()) not in pending(db)
    assert client.post("/api/undo").status_code == 200
    assert client.post("/api/redo").status_code == 200
    assert tags(db) == {SPECIES}

    other, = subject_identifications.subjects(db, 2)
    subject_identifications.decide(db, 2, {
        "observed_workspace_id": db.require_workspace_id(), "observation_id": other["observation_id"],
        "review_version": other["review_version"], "status": "unknown",
    })
    assert db.species_provenance.state(2, destination) is None


def test_replacing_photo_keywords_cannot_remove_a_subject_confirmation(scene):
    client, db = scene
    decide(scene, 0)
    before = read(client)
    db.predictions.add(before[0]["detection_id"], OTHER, .9, "bioclip")
    pid = db.predictions.get_rows(photo_ids=[3])[0]["id"]
    db.commit()
    response = client.post(f"/api/predictions/{pid}/replace-keywords")
    assert response.status_code == 409
    assert "confirmed on a subject" in response.get_json()["error"]
    assert tags(db) == {SPECIES}
    assert read(client) == before
    assert db.predictions.get_review_status(pid, db.require_workspace_id()) == "pending"


def test_reruns_reconnect_only_exact_unambiguous_verified_regions(scene):
    client, db = scene
    oid = decide(scene, 0)["observation_id"]
    original = read(client)[0]
    stale = form(scene, 0, "unknown")
    # Small enough to retain the content-addressed ID.
    moved = {**LEFT, "box": {**LEFT["box"], "x": .10001}}
    assert db.detections.save(3, [moved], "detector") == [original["detection_id"]]
    db.commit()
    assert client.put(URL, json=stale).status_code == 409
    current, orphan = read(client)
    assert current["status"] == "unreviewed" and orphan["observation_id"] == oid
    assert orphan["detection_id"] is None and orphan["box"] == LEFT["box"]
    db.detections.save(3, [{**LEFT, "frame_id": "b"*64}], "detector")
    db.commit()
    assert read(client)[1]["detection_id"] is None
    db.detections.save(3, [], "detector")
    db.commit()
    assert read(client) == [orphan]
    assert tags(db) == {SPECIES}
    new_id, = db.detections.save(3, [LEFT], "new-detector")
    db.commit()
    linked, = read(client)
    assert linked["observation_id"] == oid and linked["detection_id"] == new_id
    db.detections.save(3, [LEFT], "duplicate")
    db.commit()
    first, second, detached = read(client)
    assert first["blocked_reason"] and second["blocked_reason"]
    assert detached["observation_id"] == oid and detached["detection_id"] is None
    assert client.put(URL, json=form(scene, 0)).status_code == 409
    decide(scene, 2, "unknown")
    assert not tags(db)


def test_redrawing_a_reviewer_box_in_place_does_not_transfer_decision(scene):
    client, db = scene
    db.detections.save(3, [], "detector")
    db.detections.insert_reviewer_region(3, 99, LEFT["box"], REVIEWER_FRAME_PREFIX + FRAME, None)
    db.commit()
    decide(scene, 0)
    db.detections.update_reviewer_region(99, RIGHT["box"], REVIEWER_FRAME_PREFIX + FRAME, None)
    db.commit()
    new, detached = read(client)
    assert new["detection_id"] == 99 and new["status"] == "unreviewed"
    assert detached["status"] == "confirmed" and detached["detection_id"] is None


def test_invalid_anchors_and_wrong_photo_refused(scene):
    client, db = scene
    valid = form(scene, 0)
    assert client.put(URL.replace("/3/", "/2/"), json=valid).status_code == 409
    assert client.get(URL.replace("/3/", "/999/")).status_code == 404
    db.detections.save(3, [{**LEFT, "frame_id": None}], "detector")
    db.detections.save(3, [RIGHT], "full-image")
    db.commit()
    row, = read(client)
    assert row["blocked_reason"]
    assert client.put(URL, json=form(scene, 0)).status_code == 409
    assert not tags(db)


def test_cross_workspace_stale_edit_and_history_conflict(scene):
    client, db = scene
    first = db.require_workspace_id()
    other = db.create_workspace("Other")
    db.photo_visibility.grant(other, [3])
    db.commit()
    def switch(ws, second):
        db.workspaces.update(ws, last_opened_at=f"2099-01-01T00:00:{second:02}")
        db.commit()
        db.set_active_workspace(ws)
    switch(first, 1)
    decide(scene, 0)
    assert pending(db) == {("keyword_add", SPECIES, first), ("keyword_add", SPECIES, other)}
    stale = form(scene, 0, "unknown")
    switch(other, 2)
    assert read(client)[0]["status"] == "confirmed"
    assert client.put(URL, json=stale).status_code == 409
    decide(scene, 0, species=OTHER)
    switch(first, 3)
    assert client.put(URL, json=stale).status_code == 409
    assert client.post("/api/undo").status_code == 409
    assert client.post("/api/undo").status_code == 400
    assert tags(db) == {OTHER}


def test_reject_invalid_or_stale_forms_and_rollback_history_failure(scene, monkeypatch):
    client, db = scene
    stale = form(scene, 0)
    for change in [{"review_version": None}, {"species": ""}, {"species": None},
                   {"provenance": {"method": "model_proposed"}}, {"candidates": ["Robin"]}]:
        assert client.put(URL, json={**stale, **change}).status_code == 400
    assert not db.subject_observations.for_photo(3)
    decide(scene, 0, "unknown")
    assert client.post("/api/undo").status_code == 200
    assert client.put(URL, json=stale).status_code == 409
    def fail(*args, **kwargs):
        raise sqlite3.OperationalError("History write failed")
    monkeypatch.setattr(db, "record_edit", fail)
    with pytest.raises(sqlite3.OperationalError):
        subject_identifications.decide(db, 3, form(scene, 1))
    assert not pending(db) and not tags(db)
    assert len(db.subject_observations.for_photo(3)) == 1


@pytest.mark.parametrize("path", ["companion", "folder", "staged_same", "staged_different"])
@pytest.mark.parametrize("independent", [False, True])
def test_photo_collapse_preserves_subject_decisions_and_ownership(db, tmp_path, path, independent):
    from scanner.companions import _pair_raw_jpeg_companions
    from services import folder_merges, moves_merge
    from services.edit_history import redo_last_undo, undo_last_edit
    from test_db_moves_merge import _collision_tree
    from test_identity_collapse_paths import _fixture

    if path.startswith("staged"):
        same = path == "staged_same"
        tree = _collision_tree(db, tmp_path, same_hash=same)
        losing, survivor = ((tree["staged"], tree["survivor"]) if same
                            else (tree["survivor"], tree["staged"]))
        db.photo_visibility.grant(db.require_workspace_id(), [losing, survivor])
    else:
        source, target, survivor, losing, folder = _fixture(db, tmp_path, path)
    if independent:
        keyword_tagging.tag_photo(db, survivor, db.keywords.add(SPECIES, is_species=True))
    did, = db.detections.save(losing, [LEFT], "detector")
    db.commit()
    row, = subject_identifications.subjects(db, losing)
    edit = subject_identifications.decide(db, losing, {
        "observed_workspace_id": db.require_workspace_id(), "status": "confirmed", "species": SPECIES,
        "review_version": row["review_version"], "detection_id": did,
    })
    with db.transaction():
        if path == "folder":
            folder_merges.merge_into_existing(db, source, target, str(folder))
        elif path == "companion":
            _pair_raw_jpeg_companions(db)
        else:
            moves_merge.merge_staged_tree_into_archive(db, tree["stage_root"], tree["arch"])
    assert db.photos.get(losing) is None
    observed, = db.subject_observations.for_photo(survivor)
    assert observed["observation_id"] == edit["observation_id"]
    assert observed["species"] == SPECIES
    assert observed["frame_id"] == FRAME
    assert not list(db.conn.execute("PRAGMA foreign_key_check"))
    assert undo_last_edit(db)["id"] == edit["entry_id"]
    assert (SPECIES in {r["name"] for r in db.photo_keywords.get_for_photo(survivor)}) is independent
    assert redo_last_undo(db)["id"] == edit["entry_id"]
    assert db.subject_observations.for_photo(survivor)[0]["species"] == SPECIES


def test_deletion_removes_only_the_deleted_photos_decision_and_history(scene):
    from services import catalog_deletion

    _, db = scene
    decide(scene, 0)
    catalog_deletion.delete_photos(db, [3])
    assert not db.subject_observations.for_photo(3)
    for table in ("subject_identifications", "subject_keyword_projections", "edit_history_items"):
        assert not db.conn.execute(f"SELECT 1 FROM {table} WHERE photo_id=3").fetchone()
    assert not list(db.conn.execute("PRAGMA foreign_key_check"))


def test_overlapping_merges_refuse_to_drop_either_decision(scene):
    from repositories.identity_alternatives import IdentityMergeConflict
    from repositories.photo_row_deletion import photo_row_deletion

    client, db = scene
    decide(scene, 0, "unknown")
    db.detections.save(2, [LEFT], "detector")
    db.commit()
    other_url = URL.replace("/3/", "/2/")
    row, = client.get(other_url).get_json()["subjects"]
    response = client.put(other_url, json={"observed_workspace_id": db.require_workspace_id(),
        "review_version": row["review_version"], "detection_id": row["detection_id"],
        "status": "tentative", "candidates": [OTHER]})
    assert response.status_code == 200
    with pytest.raises(IdentityMergeConflict), db.transaction(), photo_row_deletion(db.conn) as deletion:
        deletion.delete({2: 3})
    assert read(client)[0]["status"] == "unknown"
    assert client.get(other_url).get_json()["subjects"][0]["status"] == "tentative"


def test_a_subject_decision_never_resolves_legacy_photo_uncertainty(scene):
    from services.identity_alternatives import save_alternatives

    client, db = scene
    with db.transaction():
        save_alternatives(db, [3], [SPECIES, OTHER], "Not enough detail", "A clearer photo")
    assert client.put(URL, json=form(scene, 0)).status_code == 409
    decide(scene, 0, species="Mallard")
    assert tags(db) == {"Mallard"}
    assert db.identity_alternatives.for_photos([3])[3]["status"] == "unresolved"


def test_head_and_reads_never_allocate_observations(scene):
    client, db = scene
    assert client.head(URL, json=form(scene, 0)).status_code == 200
    assert not db.subject_observations.for_photo(3)
    assert not tags(db) and not pending(db)


def test_round_trip_xmp_reread_is_not_an_independent_confirmation(scene):
    client, db = scene
    decide(scene, 0)
    keyword_tagging.tag_photo(db, 3, read(client)[0]["keyword_id"], source=None)
    db.commit()
    decide(scene, 0, "unknown")
    assert not tags(db)
    assert pending(db) == {("keyword_remove", SPECIES, db.require_workspace_id())}
