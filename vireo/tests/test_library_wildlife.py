"""The Inspector's wildlife state and writes cover the same complete selection."""


def _inspect(client, ids):
    scope = {"view": {"version": 1, "source": {"kind": "library"}}, "selection": ids}
    response = client.post("/api/library/inspector", json=scope)
    assert response.status_code == 200
    return response.get_json()


def test_inspector_wildlife_counts_changed_photos_and_undoes_once(app_and_db):
    app, db = app_and_db
    client = app.test_client()
    with db.transaction():
        db.update_photo_wildlife_excluded(1, True)
    ids = [1, 2, 3]
    path = "/api/batch/wildlife-excluded"
    assert _inspect(client, [1])["wildlife_excluded"] == 1
    assert _inspect(client, [2])["wildlife_excluded"] == 0
    mixed = _inspect(client, ids)
    assert mixed["wildlife_excluded"] == 1
    response = client.post(path, json={
        "photo_ids": ids, "excluded": True, "inspector_revision": mixed["revision"], "require_editable": True,
    })
    assert response.status_code == 200
    assert response.get_json()["photo_ids"] == [2, 3]
    assert _inspect(client, ids)["wildlife_excluded"] == 3
    assert client.post("/api/undo").status_code == 200
    assert db.photo_review.wildlife_excluded_states(ids) == {1: 1, 2: 0, 3: 0}


def test_inspector_wildlife_rechecks_states_and_eligibility_under_lock(app_and_db):
    app, db = app_and_db
    client = app.test_client()
    path = "/api/batch/wildlife-excluded"
    ids = [1, 2]
    with db.transaction():
        db.update_photo_wildlife_excluded(1, True)
    body = {"photo_ids": ids, "excluded": True, "inspector_revision": _inspect(client, ids)["revision"]}
    history = db.edit_history.list_recent()
    # The displayed count stays the same, but the affected photo changes.
    with db.transaction():
        db.update_photo_wildlife_excluded(1, False)
        db.update_photo_wildlife_excluded(2, True)
    stale = client.post(path, json=body)
    assert stale.status_code == 409
    assert db.photo_review.wildlife_excluded_states(ids) == {1: 0, 2: 1}
    body["inspector_revision"] = _inspect(client, ids)["revision"]
    with db.transaction():
        db.conn.execute("UPDATE folders SET status='missing' WHERE name='January'")
    offline = client.post(path, json=body)
    assert offline.status_code == 409
    assert offline.get_json()["code"] == "photos_unavailable"
    assert db.photo_review.wildlife_excluded_states(ids) == {1: 0, 2: 1}
    assert db.edit_history.list_recent() == history
