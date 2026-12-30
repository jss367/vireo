import contextlib
import json
import os
import sqlite3
from contextlib import contextmanager

import pytest
from services import keyword_tagging, pending_changes, photo_ingest, photo_locations, workspace_folders


def test_editor_crop_ratio_persists_in_config(app_and_db):
    import config as cfg

    app, _ = app_and_db
    client = app.test_client()
    endpoint = "/api/editor/crop-ratio"
    assert client.get(endpoint).get_json() == {"enabled": False, "aspect": None}
    preference = {"enabled": True, "aspect": 1.5}
    assert client.put(endpoint, json=preference).get_json() == preference
    assert cfg.load()["editor_crop_ratio"] == preference
    # A new client has no browser storage, as after the desktop port changes.
    assert app.test_client().get(endpoint).get_json() == preference
    response = client.put(endpoint, json={"enabled": False, "aspect": 1.5})
    assert response.get_json() == {"enabled": False, "aspect": None}
    assert cfg.load()["editor_crop_ratio"] == {"enabled": False, "aspect": None}


@pytest.mark.parametrize("existing", [{}, {"pipeline": {"w_species": 0.4}}])
def test_editor_crop_ratio_preserves_sparse_config(app_and_db, existing):
    import config as cfg

    app, _ = app_and_db
    cfg.save(existing)
    client = app.test_client()
    for preference in (
        {"enabled": True, "aspect": 1.5},
        {"enabled": False, "aspect": None},
    ):
        response = client.put("/api/editor/crop-ratio", json=preference)
        assert response.status_code == 200
        with open(cfg.CONFIG_PATH) as config_file:
            assert json.load(config_file) == {**existing, "editor_crop_ratio": preference}


def test_editor_crop_ratio_ignores_late_older_writes(app_and_db):
    app, _ = app_and_db
    client = app.test_client()
    endpoint = "/api/editor/crop-ratio"
    newest = {"enabled": True, "aspect": 1.5, "revision": 200}
    assert client.put(endpoint, json=newest).get_json() == newest
    older = {"enabled": True, "aspect": None, "revision": 100}
    assert client.put(endpoint, json=older).get_json() == newest
    assert client.get(endpoint).get_json() == newest
    disabled = {"enabled": False, "aspect": None, "revision": 300}
    assert client.put(endpoint, json=disabled).get_json() == disabled
    assert client.put(endpoint, json=newest).get_json() == disabled
    assert client.get(endpoint).get_json() == disabled


def test_editor_crop_ratio_accepts_rollover_from_max_safe_revision(app_and_db):
    """A stored revision at Number.MAX_SAFE_INTEGER can never be beaten by a
    valid JavaScript revision — ``prev + 1`` is no longer a safe integer and
    the browser can neither compute nor send it. Without a rollover exception
    the preference would be wedged until the config was hand-repaired; the
    server must accept the next legitimate write instead of rejecting it as
    stale (Codex review, PR #1729)."""
    app, _ = app_and_db
    client = app.test_client()
    endpoint = "/api/editor/crop-ratio"
    ceiling = 9007199254740991  # Number.MAX_SAFE_INTEGER
    at_max = {"enabled": True, "aspect": 1.5, "revision": ceiling}
    assert client.put(endpoint, json=at_max).get_json() == at_max
    rolled_over = {"enabled": True, "aspect": 1.3333333333, "revision": 1}
    assert client.put(endpoint, json=rolled_over).get_json() == rolled_over
    assert client.get(endpoint).get_json() == rolled_over
    # Once the counter resets, normal older-write rejection resumes.
    stale = {"enabled": True, "aspect": 1.5, "revision": 1}
    assert client.put(endpoint, json=stale).get_json() == rolled_over


@pytest.mark.parametrize("body", [
    [], {}, {"enabled": "true"}, {"enabled": True, "aspect": True},
    {"enabled": True, "aspect": 0}, {"enabled": True, "aspect": -1},
    {"enabled": True, "aspect": "1.5"}, {"enabled": True, "aspect": float("inf")},
    {"enabled": True, "aspect": 10 ** 309},
])
def test_editor_crop_ratio_rejects_invalid_values(app_and_db, body):
    app, _ = app_and_db
    client = app.test_client()
    endpoint = "/api/editor/crop-ratio"
    preference = {"enabled": True, "aspect": 1.5}
    client.put(endpoint, json=preference)
    assert client.put(endpoint, json=body).status_code == 400
    assert client.get(endpoint).get_json() == preference


def test_set_color_label(app_and_db):
    """POST /api/photos/<id>/color_label sets the color label."""
    app, db = app_and_db
    client = app.test_client()
    photos = db.photos.list_page()
    pid = photos[0]['id']

    resp = client.post(f'/api/photos/{pid}/color_label', json={'color': 'red'})
    assert resp.status_code == 200
    assert db.photo_labels.get(pid) == 'red'


def test_remove_color_label(app_and_db):
    """POST /api/photos/<id>/color_label with null removes the label."""
    app, db = app_and_db
    client = app.test_client()
    photos = db.photos.list_page()
    pid = photos[0]['id']

    client.post(f'/api/photos/{pid}/color_label', json={'color': 'blue'})
    resp = client.post(f'/api/photos/{pid}/color_label', json={'color': None})
    assert resp.status_code == 200
    assert db.photo_labels.get(pid) is None


def test_set_color_label_invalid(app_and_db):
    """POST /api/photos/<id>/color_label rejects invalid colors."""
    app, db = app_and_db
    client = app.test_client()
    photos = db.photos.list_page()
    pid = photos[0]['id']

    resp = client.post(f'/api/photos/{pid}/color_label', json={'color': 'orange'})
    assert resp.status_code == 400


def test_batch_color_label(app_and_db):
    """POST /api/batch/color_label sets labels on multiple photos."""
    app, db = app_and_db
    client = app.test_client()
    photos = db.photos.list_page()
    pids = [p['id'] for p in photos[:2]]

    resp = client.post('/api/batch/color_label', json={'photo_ids': pids, 'color': 'green'})
    assert resp.status_code == 200
    assert db.photo_labels.get(pids[0]) == 'green'
    assert db.photo_labels.get(pids[1]) == 'green'


def test_get_color_labels(app_and_db):
    """GET /api/photos/color_labels returns labels keyed by photo id."""
    app, db = app_and_db
    client = app.test_client()
    photos = db.photos.list_page()
    pids = [photo['id'] for photo in photos[:2]]
    db.photo_labels.set(pids[0], 'purple')
    db.commit()

    resp = client.get(
        f'/api/photos/color_labels?ids={pids[0]},{pids[1]},not-an-id'
    )

    assert resp.status_code == 200
    assert resp.get_json() == {str(pids[0]): 'purple'}


def test_color_label_description_round_trip(app_and_db):
    """The description API sets, reads, normalizes, and clears meanings."""
    app, db = app_and_db
    client = app.test_client()

    response = client.put(
        "/api/color-label-descriptions/red",
        json={"description": "  Used for\nreptiles  "},
    )
    assert response.status_code == 200
    assert response.get_json() == {
        "color": "red",
        "description": "Used for reptiles",
    }
    assert client.get("/api/color-label-descriptions").get_json() == {
        "red": "Used for reptiles",
    }
    assert db.photo_labels.get_descriptions() == {"red": "Used for reptiles"}

    response = client.put(
        "/api/color-label-descriptions/red", json={"description": ""}
    )
    assert response.status_code == 200
    assert response.get_json() == {"color": "red", "description": ""}
    assert client.get("/api/color-label-descriptions").get_json() == {}


def test_color_label_description_validation(app_and_db):
    """The description endpoint rejects bad colors, shapes, and long text."""
    app, _ = app_and_db
    client = app.test_client()

    assert client.put(
        "/api/color-label-descriptions/orange", json={"description": "Mammals"}
    ).status_code == 400
    assert client.put(
        "/api/color-label-descriptions/red", json={}
    ).status_code == 400
    # A non-object body is refused app-wide before it reaches the route.
    for body in (42, "description", ["description"]):
        response = client.put(
            "/api/color-label-descriptions/red", json=body
        )
        assert response.status_code == 400
        assert response.get_json()["code"] == "json_body_not_object"
    assert client.put(
        "/api/color-label-descriptions/red", json={"description": None}
    ).status_code == 400
    assert client.put(
        "/api/color-label-descriptions/red", json={"description": "x" * 121}
    ).status_code == 400


def test_color_label_routes_are_owned_by_domain_blueprint(app_and_db):
    """The extracted route group must not drift back into the app module."""
    app, _ = app_and_db
    endpoints = {
        rule.rule: rule.endpoint
        for rule in app.url_map.iter_rules()
        if rule.endpoint.startswith('photo_labels.')
    }

    assert endpoints == {
        '/api/batch/color_label': 'photo_labels.set_labels',
        '/api/color-label-descriptions': 'photo_labels.get_descriptions',
        '/api/color-label-descriptions/<color>': 'photo_labels.set_description',
        '/api/photos/<int:photo_id>/color_label': 'photo_labels.set_label',
        '/api/photos/color_labels': 'photo_labels.get_labels',
    }


def test_photo_review_routes_are_owned_by_domain_blueprint(app_and_db):
    """Rating and flag routes stay outside the legacy app module."""
    app, _ = app_and_db
    review_routes = {
        "/api/photos/<int:photo_id>/rating",
        "/api/photos/<int:photo_id>/flag",
        "/api/batch/rating",
        "/api/batch/flag",
    }
    endpoints = {
        rule.rule: rule.endpoint
        for rule in app.url_map.iter_rules()
        if rule.rule in review_routes
    }

    assert endpoints == {
        "/api/photos/<int:photo_id>/rating": "photo_review.set_rating",
        "/api/photos/<int:photo_id>/flag": "photo_review.set_flag",
        "/api/batch/rating": "photo_review.set_ratings",
        "/api/batch/flag": "photo_review.set_flags",
    }


def test_photo_review_routes_reject_photos_outside_the_library(app_and_db):
    """Individual and batch review edits reject hidden photos atomically."""
    app, db = app_and_db
    visible_id = db.photos.list_page()[0]["id"]
    db.commit()
    folder_id = workspace_folders.add_folder(db, "/photos/other-review", name="other-review", link_to_workspace=False)
    hidden_id = photo_ingest.add_photo(
        db, folder_id=folder_id,
        filename="hidden-review.jpg",
        extension=".jpg",
        file_size=10,
        file_mtime=1.0,
    )
    client = app.test_client()

    for field, value in (("rating", 4), ("flag", "flagged")):
        individual = client.post(
            f"/api/photos/{hidden_id}/{field}", json={field: value}
        )
        assert individual.status_code == 403

        batch = client.post(
            f"/api/batch/{field}",
            json={"photo_ids": [visible_id, hidden_id], field: value},
        )
        assert batch.status_code == 403

    assert db.photos.get(visible_id)["rating"] == 3
    assert db.photos.get(visible_id)["flag"] == "none"
    assert db.photos.get(hidden_id)["rating"] == 0
    assert db.photos.get(hidden_id)["flag"] == "none"


def test_photo_review_batches_skip_stale_ids_and_keep_requested_history_count(
    app_and_db,
):
    """Batch review edits retain their stale-ID and audit-description contract."""
    app, db = app_and_db
    photo_id = db.photos.list_page()[0]["id"]
    client = app.test_client()

    response = client.post(
        "/api/batch/rating",
        json={"photo_ids": [photo_id, 999999], "rating": 2},
    )

    assert response.status_code == 200
    assert response.get_json() == {"ok": True, "updated": 1}
    assert db.photos.get(photo_id)["rating"] == 2
    history = db.edit_history.list_recent()
    assert history[0]["description"] == "Set rating to 2 on 2 photos"


def test_set_rating(app_and_db):
    """POST /api/photos/<id>/rating updates rating and queues pending change."""
    app, db = app_and_db
    client = app.test_client()
    photos = db.photos.list_page()
    pid = photos[0]['id']

    resp = client.post(f'/api/photos/{pid}/rating',
                       json={'rating': 5})
    assert resp.status_code == 200

    photo = db.photos.get(pid)
    assert photo['rating'] == 5

    changes = db.pending_changes.list_all()
    assert any(c['photo_id'] == pid and c['change_type'] == 'rating' for c in changes)


def test_undo_noop_rating_edit_preserves_earlier_pending_change(app_and_db):
    """Undoing a repeated same-value rating edit should not clear the earlier pending sync."""
    app, db = app_and_db
    client = app.test_client()
    photos = db.photos.list_page()
    pid = photos[0]['id']

    resp = client.post(f'/api/photos/{pid}/rating', json={'rating': 4})
    assert resp.status_code == 200

    resp = client.post(f'/api/photos/{pid}/rating', json={'rating': 4})
    assert resp.status_code == 200

    resp = client.post('/api/undo')
    assert resp.status_code == 200

    photo = db.photos.get(pid)
    assert photo['rating'] == 4

    changes = db.pending_changes.list_all()
    rating_changes = [c for c in changes if c['photo_id'] == pid and c['change_type'] == 'rating']
    assert len(rating_changes) == 1
    assert rating_changes[0]['value'] == '4'


def test_undo_old_rating_action_does_not_clear_new_pending_change_reusing_id(app_and_db):
    """Undo must not delete unrelated pending work even if an old row id is reused."""
    app, db = app_and_db
    client = app.test_client()
    photos = db.photos.list_page()
    pid = photos[0]['id']

    resp = client.post(f'/api/photos/{pid}/rating', json={'rating': 4})
    assert resp.status_code == 200

    old_change = next(
        c for c in db.pending_changes.list_all()
        if c['photo_id'] == pid and c['change_type'] == 'rating' and c['value'] == '4'
    )
    pending_changes.clear_pending(db, [old_change['id']])
    db.commit()

    db.conn.execute(
        """INSERT INTO pending_changes (id, photo_id, change_type, value, change_token, workspace_id)
           VALUES (?, ?, ?, ?, ?, ?)""",
        (old_change['id'], pid, 'keyword_add', 'Woodpecker', 'replacement-token', db._ws_id()),
    )
    db.conn.commit()

    resp = client.post('/api/undo')
    assert resp.status_code == 200

    changes = db.pending_changes.list_all()
    assert any(
        c['id'] == old_change['id']
        and c['change_type'] == 'keyword_add'
        and c['value'] == 'Woodpecker'
        for c in changes
    )


def test_set_flag(app_and_db):
    """POST /api/photos/<id>/flag updates the flag and queues XMP sync by default."""
    app, db = app_and_db
    client = app.test_client()
    photos = db.photos.list_page()
    pid = photos[0]['id']

    resp = client.post(f'/api/photos/{pid}/flag',
                       json={'flag': 'flagged'})
    assert resp.status_code == 200

    photo = db.photos.get(pid)
    assert photo['flag'] == 'flagged'

    changes = db.pending_changes.list_all()
    assert any(
        c['photo_id'] == pid
        and c['change_type'] == 'flag'
        and c['value'] == 'flagged'
        for c in changes
    )


@contextmanager
def _active_transfer(app, db):
    import threading

    from testing.waits import synchronization_timeout
    from wait import wait_for_job_via_runner

    runner = app._job_runner
    release = threading.Event()
    transfer, _, _ = runner.start_singleton(
        "send-to-nas", lambda job: release.wait(synchronization_timeout(30)),
        singleton_key="archive", workspace_id=db.catalog_key, exclusive_workspace=True,
    )
    try:
        yield
    finally:
        release.set()
        assert wait_for_job_via_runner(runner, transfer)["status"] == "completed"


@pytest.fixture
def active_transfer(app_and_db):
    app, db = app_and_db
    with _active_transfer(app, db):
        yield app.test_client(), db


@pytest.mark.parametrize("prefix, field", [("/api", "flag"), ("/api/v1", "flag"), ("/api", "rating")])
@pytest.mark.parametrize("batch", [False, True])
def test_transfer_allows_review_edits_and_replay(active_transfer, prefix, field, batch):
    client, db = active_transfer
    photos = db.photos.list_page()[:2 if batch else 1]
    ids = [p["id"] for p in photos]
    path = f"{prefix}/batch/{field}" if batch else f"{prefix}/photos/{ids[0]}/{field}"
    headers = {"X-Vireo-Token": client.application.config["API_TOKEN"]}
    for value in (["flagged", "rejected", "none"] if field == "flag" else [5, 0]):
        before = [db.photos.get(pid)[field] for pid in ids]
        body = {field: value}
        if batch:
            body["photo_ids"] = ids
        elif field == "flag":
            body.update(observed_flag=before[0] or "none", observed_workspace_id=db.catalog_key)
        response = client.post(path, json=body, headers=headers)
        assert response.status_code == 200, response.get_json()
        assert all(db.photos.get(pid)[field] == value for pid in ids)
        entry = db.edit_history.latest_undoable()
        assert client.post("/api/undo", json={"edit_id": entry["id"]}).status_code == 200
        assert [db.photos.get(pid)[field] for pid in ids] == before
        assert client.post("/api/redo").status_code == 200
        assert all(db.photos.get(pid)[field] == value for pid in ids)
        pending = db.pending_changes.list_all()
        for pid in ids:
            changes = [c for c in pending if c["photo_id"] == pid and c["change_type"] == field]
            assert changes[-1]["value"] == str(value)


@pytest.mark.parametrize("field, value", [("flag", "flagged"), ("rating", 4)])
def test_transfer_allows_library_review_of_its_own_photos(active_transfer, field, value):
    client, db = active_transfer
    photo = db.photos.list_page()[0]
    pid = photo["id"]
    folder = db.folders.get(photo["folder_id"])
    with db.transaction():
        db.pending_archives.register("move", "/safe", folder["path"], {})
        db.pending_archives.set_state("move", "sending")
    preview = client.post("/api/library/preview", json={"view": _LIBRARY, "selection": [pid], "action": field})
    assert preview.status_code == 200, preview.get_json()
    saved = client.post(f"/api/batch/{field}", json={"library_manifest": preview.get_json()["token"], field: value})
    assert saved.status_code == 200, saved.get_json()
    assert db.photos.get(pid)[field] == value


@pytest.mark.parametrize("route", [
    "/api/species-best/choose", "/api/v1/species-best/choose", "/api/species-highlights", "/api/photo-preferences",
])
def test_transfer_allows_best_photo_choices_and_undo(app_and_db, route):
    app, db = app_and_db
    client = app.test_client()
    keyword = db.keywords.add("Bald Eagle", is_species=True)
    with db.transaction():
        for photo in db.photos.list_page()[:2]:
            keyword_tagging.tag_photo(db, photo["id"], keyword)
    first, second = [photo["id"] for photo in db.photos.list_page()[:2]]

    def chosen():
        return db.species_curation.get_highlights("Bald Eagle").get("Bald Eagle", [])

    with _active_transfer(app, db):
        response = client.post(route, json={"species": "Bald Eagle", "photo_id": first, "purpose": "species_representative"},
                               headers={"X-Vireo-Token": app.config["API_TOKEN"]})
        assert response.status_code == 200, response.get_json()
        assert chosen() == [first]
        assert client.post("/api/undo").status_code == 200
        assert chosen() == []
        assert client.post("/api/redo").status_code == 200
        assert chosen() == [first]
        for body in ({"photo_id": second}, {"photo_id": second, "direction": "up"}):
            path = "/api/species-highlights" + ("/order" if "direction" in body else "")
            assert client.post(path, json={"species": "Bald Eagle", **body}).status_code == 200
        removed = client.delete("/api/species-highlights", json={"species": "Bald Eagle", "photo_id": second})
        assert removed.get_json()["removed"]
        assert chosen() == [first]
        cleared = client.delete("/api/photo-preferences", json={"species": "Bald Eagle", "purpose": "species_representative"})
        assert cleared.status_code == 200
        assert chosen() == []


@pytest.mark.parametrize("action", ["process", "export", "collection", "color_label"])
def test_transfer_refuses_other_library_previews(active_transfer, action):
    client, db = active_transfer
    response = client.post("/api/library/preview", json={"view": _LIBRARY, "selection": [1], "action": action})
    assert response.status_code == 409
    assert response.get_json()["code"] == "workspace_busy"
    assert not db.conn.execute("SELECT 1 FROM library_manifests").fetchone()


def test_transfer_keeps_review_conflicts_and_file_guards(active_transfer):
    client, db = active_transfer
    photo = db.photos.list_page()[0]
    pid = photo["id"]
    stale = "rejected" if photo["flag"] != "rejected" else "flagged"
    response = client.post(f"/api/photos/{pid}/flag", json={"flag": "none", "observed_flag": stale})
    assert response.status_code == 409
    assert response.get_json()["code"] == "flag_conflict"
    assert db.photos.get(pid)["flag"] == photo["flag"]
    for route in ("/api/jobs/sync", "/api/jobs/move-folder", "/api/jobs/move-photos"):
        response = client.post(route, json={})
        assert response.status_code == 409
        assert response.get_json()["code"] == "workspace_busy"


_LIBRARY = {"version": 1, "source": {"kind": "library"}}


_READ_ONLY_POSTS = [
    ("/api/library/resolve", {"view": _LIBRARY}),
    ("/api/library/navigation", {"view": _LIBRARY, "section": "folders"}),
    ("/api/library/inspector", {"view": _LIBRARY, "selection": [1]}),
    ("/api/browse/species", {}),
    ("/api/browse/navigation/folders", {}),
    ("/api/photos/analysis-readiness", {"photo_ids": [1]}),
    ("/api/pipeline/plan", {}),
    ("/api/jobs/publish-site/preflight", {"include_life_list": True, "include_highlights": True}),
]


@pytest.mark.parametrize("path, body", _READ_ONLY_POSTS)
def test_transfer_allows_read_only_posts(active_transfer, path, body):
    client, _ = active_transfer
    response = client.post(path, json=body)
    assert response.status_code == 200, response.get_json()


@pytest.mark.parametrize("path, body", _READ_ONLY_POSTS)
def test_posts_allowed_during_transfer_never_write_the_catalog(app_and_db, path, body):
    app, db = app_and_db
    with contextlib.closing(sqlite3.connect(db._db_path)) as observer:
        # data_version changes when any other connection commits to the catalog.
        # No transfer runs here, because its own job record is such a commit.
        before = observer.execute("PRAGMA data_version").fetchone()
        assert app.test_client().post(path, json=body).status_code == 200
        assert observer.execute("PRAGMA data_version").fetchone() == before


@pytest.mark.parametrize("operation", ["undo", "redo"])
def test_transfer_refuses_unrelated_history_without_skipping_it(app_and_db, operation):
    app, db = app_and_db
    client = app.test_client()
    pid = db.photos.list_page()[0]["id"]
    assert client.post(f"/api/photos/{pid}/rating", json={"rating": 4}).status_code == 200
    assert client.post(f"/api/photos/{pid}/color_label", json={"color": "blue"}).status_code == 200
    if operation == "redo":
        assert client.post("/api/undo").status_code == 200
    cursor = db.edit_history.latest_undoable if operation == "undo" else db.edit_history.oldest_redoable
    entry = cursor()
    with _active_transfer(app, db):
        response = client.post(f"/api/{operation}")
        assert response.status_code == 409
        assert response.get_json()["code"] == "workspace_busy"
        assert cursor() == entry
        assert db.photos.get(pid)["rating"] == 4
    assert client.post(f"/api/{operation}").status_code == 200


def test_exclusive_workspace_change_still_blocks_review(app_and_db):
    app, db = app_and_db
    client = app.test_client()
    pid = db.photos.list_page()[0]["id"]
    with app._job_runner.workspace_mutation(db.catalog_key, exclusive=True):
        for path, body in [(f"/api/photos/{pid}/flag", {"flag": "flagged"}),
                           ("/api/batch/rating", {"photo_ids": [pid], "rating": 3}),
                           ("/api/undo", {}), ("/api/redo", {})]:
            response = client.post(path, json=body)
            assert response.status_code == 409
            assert response.get_json()["code"] == "workspace_busy"


def test_set_flag_clears_pending_xmp_when_sync_disabled(app_and_db):
    """Changing a flag with flag sync disabled clears stale queued flag writes."""
    import config as cfg

    app, db = app_and_db
    client = app.test_client()
    photos = db.photos.list_page()
    pid = photos[0]['id']

    resp = client.post(f'/api/photos/{pid}/flag', json={'flag': 'flagged'})
    assert resp.status_code == 200
    assert any(
        c['photo_id'] == pid
        and c['change_type'] == 'flag'
        and c['value'] == 'flagged'
        for c in db.pending_changes.list_all()
    )

    config = cfg.load()
    config['sync_flags_to_xmp'] = False
    cfg.save(config)

    resp = client.post(f'/api/photos/{pid}/flag', json={'flag': 'rejected'})
    assert resp.status_code == 200
    assert db.photos.get(pid)['flag'] == 'rejected'
    assert not any(
        c['photo_id'] == pid and c['change_type'] == 'flag'
        for c in db.pending_changes.list_all()
    )


def test_add_keyword_to_photo(app_and_db):
    """POST /api/photos/<id>/keywords adds keyword and queues pending change."""
    app, db = app_and_db
    client = app.test_client()
    photos = db.photos.list_page()
    pid = photos[0]['id']

    resp = client.post(f'/api/photos/{pid}/keywords',
                       json={'name': 'Woodpecker'})
    assert resp.status_code == 200

    keywords = db.photo_keywords.get_for_photo(pid)
    kw_names = {k['name'] for k in keywords}
    assert 'Woodpecker' in kw_names

    changes = db.pending_changes.list_all()
    assert any(c['photo_id'] == pid and c['change_type'] == 'keyword_add' for c in changes)


def test_remove_keyword_from_photo(app_and_db):
    """DELETE /api/photos/<id>/keywords/<kid> removes keyword and queues pending change."""
    app, db = app_and_db
    client = app.test_client()
    photos = db.photos.list_page()
    pid = photos[0]['id']

    keywords = db.photo_keywords.get_for_photo(pid)
    kid = keywords[0]['id']

    resp = client.delete(f'/api/photos/{pid}/keywords/{kid}')
    assert resp.status_code == 200

    keywords = db.photo_keywords.get_for_photo(pid)
    assert len(keywords) == 0

    changes = db.pending_changes.list_all()
    assert any(c['photo_id'] == pid and c['change_type'] == 'keyword_remove' for c in changes)


def test_undo_keyword_remove_clears_pending_change(app_and_db):
    """Undoing a keyword removal restores the tag and removes the pending delete."""
    app, db = app_and_db
    client = app.test_client()
    photos = db.photos.list_page()
    pid = photos[0]['id']

    keywords = db.photo_keywords.get_for_photo(pid)
    kid = keywords[0]['id']
    kw_name = keywords[0]['name']

    resp = client.delete(f'/api/photos/{pid}/keywords/{kid}')
    assert resp.status_code == 200

    resp = client.post('/api/undo')
    assert resp.status_code == 200

    keywords = db.photo_keywords.get_for_photo(pid)
    assert {k['name'] for k in keywords} == {kw_name}

    changes = db.pending_changes.list_all()
    assert not any(
        c['photo_id'] == pid and c['change_type'] == 'keyword_remove' and c['value'] == kw_name
        for c in changes
    )


def test_readding_removed_keyword_cancels_pending_remove(app_and_db):
    """Removing and re-adding the same keyword before sync leaves no pending keyword change."""
    app, db = app_and_db
    client = app.test_client()
    photos = db.photos.list_page()
    pid = photos[0]['id']

    keywords = db.photo_keywords.get_for_photo(pid)
    kid = keywords[0]['id']
    kw_name = keywords[0]['name']

    resp = client.delete(f'/api/photos/{pid}/keywords/{kid}')
    assert resp.status_code == 200

    resp = client.post(f'/api/photos/{pid}/keywords', json={'name': kw_name})
    assert resp.status_code == 200

    changes = db.pending_changes.list_all()
    assert not any(c['photo_id'] == pid and c['value'] == kw_name for c in changes)


def test_sync_status(app_and_db):
    """GET /api/sync/status returns pending count."""
    app, db = app_and_db
    client = app.test_client()

    resp = client.get('/api/sync/status')
    assert resp.status_code == 200
    data = resp.get_json()
    assert data['pending_count'] == 0
    assert data['pending_photo_count'] == 0
    assert data['change_type_counts'] == {}

    photos = db.photos.list_page()
    db.pending_changes.queue(photos[0]['id'], 'rating', '3')
    db.commit()

    resp = client.get('/api/sync/status')
    data = resp.get_json()
    assert data['pending_count'] == 1
    assert data['pending_photo_count'] == 1
    assert data['change_type_counts'] == {'rating': 1}


def test_sync_preview_pages_photos_with_stable_summary(app_and_db):
    """Progressive preview pages retain totals and a stable revision."""
    app, db = app_and_db
    photo_ids = [photo["id"] for photo in db.photos.list_page()[:2]]
    assert len(photo_ids) == 2
    for index, photo_id in enumerate(photo_ids, start=3):
        db.pending_changes.queue(photo_id, "rating", str(index))
        db.commit()

    client = app.test_client()
    first = client.get("/api/sync/preview?limit=1&offset=0")

    assert first.status_code == 200
    first_data = first.get_json()
    assert first_data["total_changes"] == 2
    assert first_data["total_photos"] == 2
    assert first_data["change_type_counts"] == {"rating": 2}
    assert len(first_data["photos"]) == 1
    assert first_data["has_more"] is True
    assert first_data["next_offset"] == 1
    assert first_data["revision"]

    second = client.get(
        "/api/sync/preview?limit=1&offset=1&revision="
        + first_data["revision"]
    )
    assert second.status_code == 200
    second_data = second.get_json()
    assert len(second_data["photos"]) == 1
    assert second_data["photos"][0]["photo_id"] != first_data["photos"][0]["photo_id"]
    assert second_data["total_changes"] == 2
    assert second_data["total_photos"] == 2
    assert second_data["has_more"] is False
    assert second_data["next_offset"] is None


def test_sync_preview_rejects_stale_progressive_revision(app_and_db):
    """A changed pending queue cannot be mixed into an older preview."""
    app, db = app_and_db
    photo_ids = [photo["id"] for photo in db.photos.list_page()[:2]]
    db.pending_changes.queue(photo_ids[0], "rating", "3")
    db.commit()
    client = app.test_client()
    first = client.get("/api/sync/preview?limit=1&offset=0").get_json()

    db.pending_changes.queue(photo_ids[1], "rating", "4")
    db.commit()
    stale = client.get(
        "/api/sync/preview?limit=1&offset=1&revision=" + first["revision"]
    )

    assert stale.status_code == 409
    assert stale.get_json()["code"] == "sync_preview_changed"


def test_sync_preview_revalidates_after_final_page_enrichment(
    app_and_db, tmp_path,
):
    """A queue write during slow final-page enrichment returns a conflict."""
    from web import sync as web_sync

    app, db = app_and_db
    photo_ids = [photo["id"] for photo in db.photos.list_page()[:2]]
    first_photo = db.photos.get(photo_ids[0])
    db.conn.execute(
        "UPDATE folders SET path = ? WHERE id = ?",
        (str(tmp_path), first_photo["folder_id"]),
    )
    db.conn.commit()
    db.pending_changes.queue(photo_ids[0], "rating", "3")
    db.commit()
    original_read = web_sync.read_sync_preview_metadata
    mutated = False

    def mutate_queue_during_read(path):
        nonlocal mutated
        if not mutated:
            mutated = True
            db.pending_changes.queue(photo_ids[1], "rating", "4")
            db.commit()
        return original_read(path)

    web_sync.read_sync_preview_metadata = mutate_queue_during_read
    try:
        response = app.test_client().get(
            "/api/sync/preview?limit=25&offset=0"
        )
    finally:
        web_sync.read_sync_preview_metadata = original_read

    assert response.status_code == 409
    assert response.get_json()["code"] == "sync_preview_changed"


def test_sync_preview_reuses_snapshot_across_page_requests(app_and_db):
    """Subsequent page requests skip the full pending-changes scan.

    Progressive loading otherwise re-fetches and re-hashes every pending
    change on every page request, making preview preparation quadratic in
    queue size (Codex review, PR #1483). Once the snapshot for a revision
    is cached, later pages must not re-query ``pending_changes``.
    """
    app, db = app_and_db
    photo_ids = [photo["id"] for photo in db.photos.list_page()[:3]]
    assert len(photo_ids) == 3
    for index, photo_id in enumerate(photo_ids, start=1):
        db.pending_changes.queue(photo_id, "rating", str(index))
        db.commit()

    client = app.test_client()
    first = client.get("/api/sync/preview?limit=2&offset=0").get_json()
    assert first["total_photos"] == 3
    assert first["revision"]
    revision = first["revision"]

    from web import sync as web_sync

    call_count = {"n": 0}
    original_build = web_sync._sync_preview_build_snapshot

    def counting_build(*args, **kwargs):
        call_count["n"] += 1
        return original_build(*args, **kwargs)

    web_sync._sync_preview_build_snapshot = counting_build
    try:
        second = client.get(
            f"/api/sync/preview?limit=2&offset=2&revision={revision}"
        ).get_json()
    finally:
        web_sync._sync_preview_build_snapshot = original_build

    assert second["revision"] == revision
    assert len(second["photos"]) == 1
    # The cached snapshot serves page 2 — no re-scan of pending_changes.
    assert call_count["n"] == 0


def test_sync_preview_cache_isolated_by_database(app_and_db, tmp_path):
    """Matching workspace revisions from separate catalogs never cross-read.

    Workspace IDs and pending-change IDs restart in every catalog. A cache
    keyed only by ``(workspace_id, revision)`` can therefore return filenames
    and folders from another database in the same process.
    """
    from db import Database
    from web import sync as web_sync

    _app, first_db = app_and_db
    first_photo = first_db.photos.list_page()[0]
    first_db.pending_changes.queue(first_photo["id"], "rating", "3")
    first_db.commit()
    first_snapshot = web_sync._sync_preview_get_snapshot(
        first_db, first_db._ws_id(), None,
    )

    second_db = Database(str(tmp_path / "second-catalog.db"))
    try:
        second_ws = second_db.catalog_key
        second_db.commit()
        second_db.verify_catalog_key(second_ws)
        second_folder = workspace_folders.add_folder(
            second_db, str(tmp_path / "second-photos"), name="second-photos",
        )
        workspace_folders.add_workspace_folder(second_db, second_ws, second_folder)
        second_photo = photo_ingest.add_photo(
            second_db, folder_id=second_folder,
            filename="second.jpg",
            extension=".jpg",
            file_size=10,
            file_mtime=1.0,
        )
        second_db.pending_changes.queue(second_photo, "rating", "3")
        second_db.commit()
        second_snapshot = web_sync._sync_preview_get_snapshot(
            second_db, second_ws, first_snapshot["revision"],
        )
    finally:
        second_db.close()

    assert second_snapshot["all_photos"][0]["filename"] == "second.jpg"
    assert second_snapshot["all_photos"][0]["folder"] == str(
        tmp_path / "second-photos"
    )


def test_sync_preview_cache_evicts_obsolete_workspace_revision(app_and_db):
    """A changed queue replaces, rather than accumulates, its old snapshot."""
    from web import sync as web_sync

    _app, db = app_and_db
    ws_id = db._ws_id()
    database_key = os.path.abspath(db._db_path)
    photos = db.photos.list_page()[:2]
    db.pending_changes.queue(photos[0]["id"], "rating", "3")
    db.commit()
    first_snapshot = web_sync._sync_preview_get_snapshot(db, ws_id, None)

    db.pending_changes.queue(photos[1]["id"], "rating", "4")
    db.commit()
    second_snapshot = web_sync._sync_preview_get_snapshot(db, ws_id, None)

    assert second_snapshot["revision"] != first_snapshot["revision"]
    with web_sync._SYNC_PREVIEW_SNAPSHOTS_LOCK:
        workspace_keys = [
            key
            for key in web_sync._SYNC_PREVIEW_SNAPSHOTS
            if key[:2] == (database_key, ws_id)
        ]
    assert workspace_keys == [
        (database_key, ws_id, second_snapshot["revision"])
    ]


def test_sync_preview_detects_top_id_replacement(app_and_db):
    """A delete+insert that reuses the top pending_changes.id must not hit cache.

    ``pending_changes.id`` is a plain INTEGER PRIMARY KEY (no
    AUTOINCREMENT), so SQLite reuses the highest deleted id on the
    next INSERT. A COUNT/MAX/SUM aggregate fingerprint would stay
    identical across such a replacement and the client would receive
    the stale cached snapshot (Codex review, PR #1483). The per-workspace
    ``pending_changes_version`` counter must bump on both the DELETE and
    the INSERT so the second request rebuilds against the new row.
    """
    app, db = app_and_db
    photo_ids = [photo["id"] for photo in db.photos.list_page()[:2]]
    assert len(photo_ids) == 2
    original_token = db.pending_changes.queue(photo_ids[0], "rating", "3")
    db.commit()
    assert original_token is not None

    client = app.test_client()
    first = client.get("/api/sync/preview?limit=1&offset=0").get_json()
    assert first["total_photos"] == 1
    first_change = first["photos"][0]["changes"][0]
    original_id = first_change["id"]

    # Replace the sole pending row with a different change on a different
    # photo. Same value and same change_type keep the aggregate identical
    # (count=1, max_id=sum_id, and the reused id preserves both). Only a
    # write-generation counter — not the aggregate — will notice.
    db.conn.execute("DELETE FROM pending_changes WHERE id = ?", (original_id,))
    db.conn.commit()
    reused_token = db.pending_changes.queue(photo_ids[1], "rating", "3")
    db.commit()
    assert reused_token is not None
    reused_id = db.conn.execute(
        "SELECT id FROM pending_changes WHERE change_token = ?",
        (reused_token,),
    ).fetchone()[0]
    # Precondition for the regression: SQLite reused the deleted top id.
    # The whole point of this test is to exercise that reuse, so bail out
    # loudly if the platform's SQLite ever changes and we're no longer
    # testing what we think we are.
    assert reused_id == original_id

    second = client.get("/api/sync/preview?limit=1&offset=0").get_json()
    assert second["total_photos"] == 1
    served_change = second["photos"][0]
    assert served_change["photo_id"] == photo_ids[1]
    assert second["revision"] != first["revision"]


def test_sync_preview_describes_location_keyword_as_xmp_delta(
    client_with_photo,
):
    """The internal ``effective`` token never stands in for a location value."""
    import config as cfg
    from xmp import write_gps_location

    app, db, photo_id = client_with_photo
    config = cfg.load()
    config["write_assigned_location_to_xmp"] = True
    cfg.save(config)

    florida_id = db.conn.execute(
        "INSERT INTO keywords (name, type) VALUES ('Florida', 'location')"
    ).lastrowid
    tallahassee_id = db.conn.execute(
        "INSERT INTO keywords "
        "(name, parent_id, type, latitude, longitude) "
        "VALUES ('Tallahassee', ?, 'location', 30.4383, -84.2807)",
        (florida_id,),
    ).lastrowid
    db.conn.commit()
    db.set_photo_location(photo_id, tallahassee_id)
    db.commit()
    db.pending_changes.queue(photo_id, "location", "effective")
    db.commit()

    photo = db.photos.get(photo_id)
    folder = db.conn.execute(
        "SELECT path FROM folders WHERE id = ?", (photo["folder_id"],)
    ).fetchone()["path"]
    write_gps_location(
        os.path.join(folder, "test.xmp"),
        48.8566,
        2.3522,
        source="keyword",
    )

    response = app.test_client().get("/api/sync/preview")

    assert response.status_code == 200
    change = response.get_json()["photos"][0]["changes"][0]
    assert change["presentation"] == {
        "field": "Location",
        "action": "updated",
        "before": "48.85660, 2.35220",
        "after": "Tallahassee, Florida",
        "after_detail": "30.43830, -84.28070 · from a location keyword",
    }


def test_sync_preview_keeps_location_assignment_clear_when_xmp_writes_are_disabled(
    client_with_photo,
):
    """The Vireo assignment stays primary even when XMP GPS is disabled."""
    app, db, photo_id = client_with_photo
    location_id = db.conn.execute(
        "INSERT INTO keywords "
        "(name, type, latitude, longitude) "
        "VALUES ('Tallahassee', 'location', 30.4383, -84.2807)"
    ).lastrowid
    db.conn.commit()
    db.set_photo_location(photo_id, location_id)
    db.commit()
    db.pending_changes.queue(photo_id, "location", "effective")
    db.commit()

    response = app.test_client().get("/api/sync/preview")

    assert response.status_code == 200
    payload = response.get_json()
    assert payload["location_sync_enabled"] is False
    change = payload["photos"][0]["changes"][0]
    assert change["presentation"] == {
        "field": "Location",
        "action": "added",
        "before": "No XMP sidecar",
        "after": "Tallahassee",
        "after_detail": (
            "Tallahassee is assigned in Vireo; writing its GPS to XMP is turned off"
        ),
    }


def test_sync_preview_does_not_promise_rating_write_without_sidecar(
    client_with_photo,
):
    """Rating sync cannot create a sidecar, so the preview says it stays in Vireo."""
    app, db, photo_id = client_with_photo
    db.pending_changes.queue(photo_id, "rating", "5")
    db.commit()

    response = app.test_client().get("/api/sync/preview")

    assert response.status_code == 200
    change = response.get_json()["photos"][0]["changes"][0]
    assert change["presentation"] == {
        "field": "XMP rating",
        "action": "unchanged",
        "before": "No XMP sidecar",
        "after": "No XMP sidecar",
        "after_detail": (
            "5 stars stays in Vireo; rating sync only updates an existing, "
            "readable XMP sidecar"
        ),
    }
    assert change["creates_xmp_sidecar"] is False
    assert change["rating_requires_sidecar"] is True


def test_sync_preview_accounts_for_selected_change_creating_rating_sidecar(
    client_with_photo,
):
    """A selected keyword write creates the sidecar before rating sync runs."""
    app, db, photo_id = client_with_photo
    db.pending_changes.queue(photo_id, "rating", "5")
    db.commit()
    db.pending_changes.queue(photo_id, "keyword_add", "Raptor")
    db.commit()

    response = app.test_client().get("/api/sync/preview")

    assert response.status_code == 200
    changes = {
        change["type"]: change
        for change in response.get_json()["photos"][0]["changes"]
    }
    rating = changes["rating"]
    assert changes["keyword_add"]["creates_xmp_sidecar"] is True
    assert rating["rating_requires_sidecar"] is True
    assert rating["presentation"] == rating["presentation_with_sidecar"]
    assert rating["presentation_with_sidecar"] == {
        "field": "Rating",
        "action": "updated",
        "before": "No XMP sidecar",
        "after": "5 stars",
        "after_detail": "Another selected change creates the XMP sidecar first",
    }
    assert rating["presentation_without_sidecar"]["action"] == "unchanged"


def test_sync_preview_reports_rating_persisted_when_location_creates_sidecar(
    client_with_photo,
):
    """Assigned GPS with the toggle on creates the sidecar before rating runs.

    ``sync.py`` writes ``write_gps_location`` before ``write_rating``, so
    the rating actually lands in the new sidecar. The preview must mirror
    that instead of reporting the rating as staying in Vireo.
    """
    import config as cfg

    app, db, photo_id = client_with_photo
    config = cfg.load()
    config["write_assigned_location_to_xmp"] = True
    cfg.save(config)

    location_id = db.conn.execute(
        "INSERT INTO keywords "
        "(name, type, latitude, longitude) "
        "VALUES ('Tallahassee', 'location', 30.4383, -84.2807)"
    ).lastrowid
    db.conn.commit()
    db.set_photo_location(photo_id, location_id)
    db.commit()
    db.pending_changes.queue(photo_id, "rating", "4")
    db.commit()
    db.pending_changes.queue(photo_id, "location", "effective")
    db.commit()

    response = app.test_client().get("/api/sync/preview")

    assert response.status_code == 200
    changes = {
        change["type"]: change
        for change in response.get_json()["photos"][0]["changes"]
    }
    assert changes["location"]["creates_xmp_sidecar"] is True
    rating = changes["rating"]
    assert rating["presentation"] == rating["presentation_with_sidecar"]
    assert rating["presentation_with_sidecar"]["action"] == "updated"
    assert rating["presentation_with_sidecar"]["after"] == "4 stars"


def test_sync_preview_does_not_persist_rating_when_location_lacks_gps(
    client_with_photo,
):
    """A location keyword without coordinates cannot create the sidecar."""
    import config as cfg

    app, db, photo_id = client_with_photo
    config = cfg.load()
    config["write_assigned_location_to_xmp"] = True
    cfg.save(config)

    # No latitude/longitude on the keyword -- ``sync.py`` will call
    # ``remove_vireo_gps_location`` here, which never creates a sidecar.
    location_id = db.conn.execute(
        "INSERT INTO keywords (name, type) VALUES ('Placeholder', 'location')"
    ).lastrowid
    db.conn.commit()
    db.set_photo_location(photo_id, location_id)
    db.commit()
    db.pending_changes.queue(photo_id, "rating", "2")
    db.commit()
    db.pending_changes.queue(photo_id, "location", "effective")
    db.commit()

    response = app.test_client().get("/api/sync/preview")

    assert response.status_code == 200
    changes = {
        change["type"]: change
        for change in response.get_json()["photos"][0]["changes"]
    }
    assert changes["location"]["creates_xmp_sidecar"] is False
    assert changes["location"]["presentation"] == {
        "field": "Location",
        "action": "added",
        "before": "No XMP sidecar",
        "after": "Placeholder",
        "after_detail": (
            "Placeholder is assigned in Vireo; it has no GPS coordinates "
            "to write to XMP"
        ),
    }
    assert changes["rating"]["presentation"]["action"] == "unchanged"


def test_sync_preview_reports_rating_persisted_when_edit_recipe_creates_sidecar(
    client_with_photo,
):
    """A non-empty edit recipe creates a sidecar through SidecarEditor."""
    app, db, photo_id = client_with_photo
    db.pending_changes.queue(photo_id, "rating", "5")
    db.commit()
    db.pending_changes.queue(photo_id, "edit_recipe", '{"exposure": 0.5}')
    db.commit()

    response = app.test_client().get("/api/sync/preview")

    assert response.status_code == 200
    changes = {
        change["type"]: change
        for change in response.get_json()["photos"][0]["changes"]
    }
    assert changes["edit_recipe"]["creates_xmp_sidecar"] is True
    assert changes["rating"]["presentation"]["action"] == "updated"
    assert changes["rating"]["presentation"]["after"] == "5 stars"


def test_sync_preview_shows_hierarchical_keyword_before_removal(
    client_with_photo,
):
    """A hierarchy-only keyword removal shows the XMP value it will delete."""
    from xmp import write_sidecar

    app, db, photo_id = client_with_photo
    photo = db.photos.get(photo_id)
    folder = db.conn.execute(
        "SELECT path FROM folders WHERE id = ?", (photo["folder_id"],)
    ).fetchone()["path"]
    write_sidecar(
        os.path.join(folder, "test.xmp"),
        flat_keywords=set(),
        hierarchical_keywords={"Animals|Birds|Raptor"},
    )
    db.pending_changes.queue(photo_id, "keyword_remove", "Birds")
    db.commit()

    response = app.test_client().get("/api/sync/preview")

    assert response.status_code == 200
    change = response.get_json()["photos"][0]["changes"][0]
    assert change["presentation"] == {
        "field": "Keyword",
        "action": "removed",
        "before": "Animals › Birds › Raptor",
        "after": "Not in XMP",
    }


def test_sync_preview_reports_flat_and_hierarchy_when_both_will_be_removed(
    client_with_photo,
):
    """Solo keyword_remove drops flat + hierarchy; both must show in the review."""
    from xmp import write_sidecar

    app, db, photo_id = client_with_photo
    photo = db.photos.get(photo_id)
    folder = db.conn.execute(
        "SELECT path FROM folders WHERE id = ?", (photo["folder_id"],)
    ).fetchone()["path"]
    write_sidecar(
        os.path.join(folder, "test.xmp"),
        flat_keywords={"Raptor"},
        hierarchical_keywords={"Animals|Birds|Raptor"},
    )
    db.pending_changes.queue(photo_id, "keyword_remove", "Raptor")
    db.commit()

    response = app.test_client().get("/api/sync/preview")

    assert response.status_code == 200
    change = response.get_json()["photos"][0]["changes"][0]
    assert change["paired_keyword_rename"] is False
    assert change["presentation"] == {
        "field": "Keyword",
        "action": "removed",
        "before": "Raptor; Animals › Birds › Raptor",
        "after": "Not in XMP",
    }


def test_sync_preview_preserves_hierarchy_during_paired_keyword_rename(
    client_with_photo,
):
    """A normalized add/remove pair only replaces the flat XMP spelling."""
    from xmp import write_sidecar

    app, db, photo_id = client_with_photo
    photo = db.photos.get(photo_id)
    folder = db.conn.execute(
        "SELECT path FROM folders WHERE id = ?", (photo["folder_id"],)
    ).fetchone()["path"]
    write_sidecar(
        os.path.join(folder, "test.xmp"),
        flat_keywords=set(),
        hierarchical_keywords={"Animals|Birds|Raptor"},
    )
    db.pending_changes.queue(photo_id, "keyword_remove", "Birds")
    db.commit()
    db.pending_changes.queue(photo_id, "keyword_add", "Birds")
    db.commit()

    response = app.test_client().get("/api/sync/preview")

    assert response.status_code == 200
    changes = {
        change["type"]: change
        for change in response.get_json()["photos"][0]["changes"]
    }
    removal = changes["keyword_remove"]
    assert removal["paired_keyword_rename"] is True
    assert removal["auto_includes_keyword_add"] is True
    assert removal["creates_xmp_sidecar"] is True
    assert removal["presentation"] == {
        "field": "Keyword hierarchy",
        "action": "unchanged",
        "before": "Animals › Birds › Raptor",
        "after": "Animals › Birds › Raptor",
        "after_detail": (
            "The matching keyword addition replaces only the flat spelling; "
            "this hierarchy stays in XMP"
        ),
    }


def test_sync_preview_clears_rename_flags_after_discarding_paired_keyword_add(
    client_with_photo,
):
    """Discarding one half of an add/remove pair must un-pair the survivor.

    Before the fix, the frontend cached the preview locally and only
    dropped the discarded change from the list, leaving the surviving
    keyword_remove flagged as ``paired_keyword_rename=True`` and
    ``creates_xmp_sidecar=True``. A rating queued alongside that pair
    then displayed as if the sidecar would be created, but the actual
    sync produced no sidecar and silently dropped the rating. Refetching
    the preview after discard must yield up-to-date flags so the rating
    presentation and sync payload agree.
    """
    from xmp import write_sidecar

    app, db, photo_id = client_with_photo
    photo = db.photos.get(photo_id)
    folder = db.conn.execute(
        "SELECT path FROM folders WHERE id = ?", (photo["folder_id"],)
    ).fetchone()["path"]
    write_sidecar(
        os.path.join(folder, "test.xmp"),
        flat_keywords=set(),
        hierarchical_keywords={"Animals|Birds|Raptor"},
    )
    db.pending_changes.queue(photo_id, "keyword_remove", "Birds")
    db.commit()
    db.pending_changes.queue(photo_id, "keyword_add", "Birds")
    db.commit()
    db.pending_changes.queue(photo_id, "rating", "4")
    db.commit()

    client = app.test_client()
    initial = client.get("/api/sync/preview").get_json()
    changes = {c["type"]: c for c in initial["photos"][0]["changes"]}
    assert changes["keyword_remove"]["paired_keyword_rename"] is True
    assert changes["keyword_remove"]["creates_xmp_sidecar"] is True
    add_id = changes["keyword_add"]["id"]

    resp = client.post("/api/sync/discard", json={"change_ids": [add_id]})
    assert resp.status_code == 200

    refreshed = client.get("/api/sync/preview").get_json()
    after = {c["type"]: c for c in refreshed["photos"][0]["changes"]}
    assert "keyword_add" not in after
    removal = after["keyword_remove"]
    assert removal["paired_keyword_rename"] is False
    assert removal["auto_includes_keyword_add"] is False
    assert removal["creates_xmp_sidecar"] is False
    assert removal["presentation"]["action"] == "removed"


def test_sync_preview_treats_flag_as_unchanged_when_sync_is_disabled(
    client_with_photo,
):
    """A stale queued flag does not promise an XMP write after opt-out."""
    import config as cfg
    from xmp import write_pick_flag

    app, db, photo_id = client_with_photo
    photo = db.photos.get(photo_id)
    folder = db.conn.execute(
        "SELECT path FROM folders WHERE id = ?", (photo["folder_id"],)
    ).fetchone()["path"]
    write_pick_flag(os.path.join(folder, "test.xmp"), "rejected")
    db.pending_changes.queue(photo_id, "flag", "flagged")
    db.commit()
    config = cfg.load()
    config["sync_flags_to_xmp"] = False
    cfg.save(config)

    response = app.test_client().get("/api/sync/preview")

    assert response.status_code == 200
    change = response.get_json()["photos"][0]["changes"][0]
    assert change["creates_xmp_sidecar"] is False
    assert change["presentation"] == {
        "field": "XMP flag",
        "action": "unchanged",
        "before": "Rejected",
        "after": "Rejected",
        "after_detail": "Picked stays in Vireo; flag sync to XMP is turned off",
    }


def test_sync_preview_does_not_promise_removal_from_unreadable_xmp(
    client_with_photo,
):
    """Keyword removal cannot modify a corrupt sidecar."""
    app, db, photo_id = client_with_photo
    photo = db.photos.get(photo_id)
    folder = db.conn.execute(
        "SELECT path FROM folders WHERE id = ?", (photo["folder_id"],)
    ).fetchone()["path"]
    with open(os.path.join(folder, "test.xmp"), "w") as sidecar:
        sidecar.write("not xml")
    db.pending_changes.queue(photo_id, "keyword_remove", "Raptor")
    db.commit()

    response = app.test_client().get("/api/sync/preview")

    assert response.status_code == 200
    change = response.get_json()["photos"][0]["changes"][0]
    assert change["presentation"] == {
        "field": "XMP keyword",
        "action": "unchanged",
        "before": "Unreadable XMP sidecar",
        "after": "Unreadable XMP sidecar",
        "after_detail": (
            "Raptor cannot be removed because the XMP sidecar is unreadable"
        ),
    }


@pytest.mark.parametrize("existing, action, before", [
    (None, "added", "No XMP sidecar"),
    ({"Raptor"}, "added", "Not in XMP"),
    ({"Western meadowlark"}, "unchanged", "Western meadowlark"),
    ({"western meadowlark"}, "updated", "western meadowlark"),
    (
        {"Western meadowlark", "western meadowlark"},
        "updated", "Western meadowlark; western meadowlark",
    ),
    (
        {"‘Western meadowlark", "western meadowlark"},
        "updated", "western meadowlark; ‘Western meadowlark",
    ),
])
def test_sync_preview_keyword_add_matches_actual_sidecar_change(
    client_with_photo, existing, action, before,
):
    """An existing keyword is unchanged; spelling variants are rewritten."""
    from pathlib import Path

    from sync import sync_to_xmp
    from xmp import read_sync_preview_metadata, write_sidecar

    app, db, photo_id = client_with_photo
    photo = db.photos.get(photo_id)
    folder = db.conn.execute(
        "SELECT path FROM folders WHERE id = ?", (photo["folder_id"],),
    ).fetchone()["path"]
    sidecar = Path(folder) / "test.xmp"
    hierarchy = {"Birds|Western meadowlark"}
    if existing is not None:
        write_sidecar(sidecar, flat_keywords=existing, hierarchical_keywords=hierarchy)
    original_bytes = sidecar.read_bytes() if sidecar.exists() else None
    db.pending_changes.queue(photo_id, "keyword_add", "Western meadowlark")
    db.commit()

    response = app.test_client().get("/api/sync/preview")

    assert response.status_code == 200
    presentation = response.get_json()["photos"][0]["changes"][0]["presentation"]
    assert presentation["field"] == "Keyword"
    assert presentation["action"] == action
    assert presentation["before"] == before
    assert presentation["after"] == "Western meadowlark"
    if action == "unchanged":
        assert presentation["after_detail"] == "This keyword is already in XMP"

    result = sync_to_xmp(db)

    assert result["synced"] == 1
    assert result["failed"] == 0
    assert not db.pending_changes.list_all()
    metadata = read_sync_preview_metadata(sidecar)
    assert metadata["keywords"] == (existing or set()) - {
        "western meadowlark", "‘Western meadowlark",
    } | {"Western meadowlark"}
    assert metadata["hierarchical_keywords"] == (hierarchy if existing is not None else set())
    if action == "unchanged":
        assert sidecar.read_bytes() == original_bytes


def test_sync_preview_treats_absent_keyword_removal_as_unchanged(
    client_with_photo,
):
    """A keyword removal against a missing sidecar accurately reports a no-op."""
    app, db, photo_id = client_with_photo
    db.pending_changes.queue(photo_id, "keyword_remove", "Raptor")
    db.commit()

    response = app.test_client().get("/api/sync/preview")

    assert response.status_code == 200
    change = response.get_json()["photos"][0]["changes"][0]
    assert change["presentation"] == {
        "field": "XMP keyword",
        "action": "unchanged",
        "before": "No XMP sidecar",
        "after": "No XMP sidecar",
        "after_detail": "No XMP sidecar contains Raptor to remove",
    }


def test_sync_preview_reports_paired_flat_rename_as_replacement(
    client_with_photo,
):
    """A paired keyword_add/remove targeting an existing flat variant shows as replaced.

    The sync path dispatches the removal through the flat-only path and
    then ``write_sidecar`` writes the clean spelling, so the sidecar ends
    with the paired add's value. Reporting the remove side as
    ``Not in XMP`` hides that the keyword survives with a canonicalized
    spelling; the review must present it as an unchanged keyword whose
    flat entry is rewritten by the paired addition.
    """
    from xmp import write_sidecar

    app, db, photo_id = client_with_photo
    photo = db.photos.get(photo_id)
    folder = db.conn.execute(
        "SELECT path FROM folders WHERE id = ?", (photo["folder_id"],)
    ).fetchone()["path"]
    # Existing flat variant with a smart quote; both pending values
    # normalize to the same key so ``sync_to_xmp`` pairs them.
    write_sidecar(
        os.path.join(folder, "test.xmp"),
        flat_keywords={"‘apapane"},
        hierarchical_keywords=set(),
    )
    db.pending_changes.queue(photo_id, "keyword_remove", "‘apapane")
    db.commit()
    db.pending_changes.queue(photo_id, "keyword_add", "apapane")
    db.commit()

    response = app.test_client().get("/api/sync/preview")

    assert response.status_code == 200
    changes = {
        change["type"]: change
        for change in response.get_json()["photos"][0]["changes"]
    }
    removal = changes["keyword_remove"]
    assert removal["paired_keyword_rename"] is True
    assert removal["auto_includes_keyword_add"] is True
    assert removal["creates_xmp_sidecar"] is True
    assert removal["presentation"] == {
        "field": "Keyword",
        "action": "unchanged",
        "before": "‘apapane",
        "after": "apapane",
        "after_detail": (
            "The matching keyword addition rewrites this flat spelling; "
            "the keyword itself stays in XMP"
        ),
    }


def test_sync_preview_skips_writes_when_folder_is_offline(client_with_photo):
    """A photo whose folder is unmounted must not promise XMP writes.

    ``sync_to_xmp`` guards every write with
    ``os.path.isdir(os.path.dirname(xmp_path))`` and skips the photo with
    ``folder not accessible`` when the check fails (a common NAS-offline
    case). The preview endpoint would otherwise ask
    ``read_sync_preview_metadata`` to inspect the unreachable path,
    which treats it as an absent sidecar and surfaces writes such as
    ``No XMP sidecar → Raptor`` for keyword additions that will never
    actually run.
    """
    import shutil

    app, db, photo_id = client_with_photo
    photo = db.photos.get(photo_id)
    folder = db.conn.execute(
        "SELECT path FROM folders WHERE id = ?", (photo["folder_id"],)
    ).fetchone()["path"]

    db.pending_changes.queue(photo_id, "keyword_add", "Raptor")
    db.commit()
    db.pending_changes.queue(photo_id, "rating", "4")
    db.commit()

    # Simulate the NAS going offline between when the photo was cataloged
    # and when the preview is opened.
    shutil.rmtree(folder)

    response = app.test_client().get("/api/sync/preview")

    assert response.status_code == 200
    photos = response.get_json()["photos"]
    assert len(photos) == 1
    assert photos[0]["folder_offline"] is True
    changes = {change["type"]: change for change in photos[0]["changes"]}
    offline_detail = (
        "Sync will skip this photo because its folder is offline; "
        "no XMP will be written"
    )
    assert changes["keyword_add"]["creates_xmp_sidecar"] is False
    assert changes["keyword_add"]["presentation"] == {
        "field": "Keyword",
        "action": "unchanged",
        "before": "Folder not accessible",
        "after": "Folder not accessible",
        "after_detail": offline_detail,
    }
    # Rating normally splits its presentation based on whether another
    # selected change will create the sidecar. An offline folder makes
    # sidecar creation impossible, so both variants collapse to the same
    # "folder not accessible" message and the rating is not asked to
    # split at all.
    assert changes["rating"].get("rating_requires_sidecar") is not True
    assert changes["rating"]["presentation"] == {
        "field": "Rating",
        "action": "unchanged",
        "before": "Folder not accessible",
        "after": "Folder not accessible",
        "after_detail": offline_detail,
    }


def test_sync_preview_does_not_promise_edit_clear_from_unreadable_xmp(
    client_with_photo,
):
    """Clearing a Vireo edit marker cannot modify a corrupt sidecar."""
    app, db, photo_id = client_with_photo
    photo = db.photos.get(photo_id)
    folder = db.conn.execute(
        "SELECT path FROM folders WHERE id = ?", (photo["folder_id"],)
    ).fetchone()["path"]
    with open(os.path.join(folder, "test.xmp"), "w") as sidecar:
        sidecar.write("not xml")
    db.pending_changes.queue(photo_id, "edit_recipe", "")
    db.commit()

    response = app.test_client().get("/api/sync/preview")

    assert response.status_code == 200
    change = response.get_json()["photos"][0]["changes"][0]
    assert change["presentation"] == {
        "field": "XMP photo edits",
        "action": "unchanged",
        "before": "Unreadable XMP sidecar",
        "after": "Unreadable XMP sidecar",
        "after_detail": (
            "The Vireo edit marker cannot be cleared because the XMP sidecar "
            "is unreadable"
        ),
    }


def test_sync_preview_treats_absent_edit_marker_clear_as_unchanged(
    client_with_photo,
):
    """A clear against a missing sidecar accurately reports a no-op."""
    app, db, photo_id = client_with_photo
    db.pending_changes.queue(photo_id, "edit_recipe", "")
    db.commit()

    response = app.test_client().get("/api/sync/preview")

    assert response.status_code == 200
    change = response.get_json()["photos"][0]["changes"][0]
    assert change["presentation"] == {
        "field": "XMP photo edits",
        "action": "unchanged",
        "before": "No XMP sidecar",
        "after": "No XMP sidecar",
        "after_detail": "No XMP sidecar contains Vireo edits to clear",
    }


def test_edit_history_recorded_on_rating(app_and_db):
    """Setting a rating records an entry in edit_history."""
    app, db = app_and_db
    client = app.test_client()
    photos = db.photos.list_page()
    pid = photos[0]['id']

    client.post(f'/api/photos/{pid}/rating', json={'rating': 5})

    history = db.edit_history.list_recent()
    assert len(history) == 1
    assert history[0]['action_type'] == 'rating'
    assert 'rating' in history[0]['description'].lower()


def test_edit_history_recorded_on_flag(app_and_db):
    """Setting a flag records an entry in edit_history."""
    app, db = app_and_db
    client = app.test_client()
    photos = db.photos.list_page()
    pid = photos[0]['id']

    client.post(f'/api/photos/{pid}/flag', json={'flag': 'flagged'})

    history = db.edit_history.list_recent()
    assert len(history) == 1
    assert history[0]['action_type'] == 'flag'


def test_edit_history_recorded_on_keyword_add(app_and_db):
    """Adding a keyword records an entry in edit_history."""
    app, db = app_and_db
    client = app.test_client()
    photos = db.photos.list_page()
    pid = photos[0]['id']

    client.post(f'/api/photos/{pid}/keywords', json={'name': 'Eagle'})

    history = db.edit_history.list_recent()
    assert len(history) == 1
    assert history[0]['action_type'] == 'keyword_add'


def test_edit_history_recorded_on_keyword_remove(app_and_db):
    """Removing a keyword records an entry in edit_history."""
    app, db = app_and_db
    client = app.test_client()
    photos = db.photos.list_page()
    pid = photos[0]['id']
    keywords = db.photo_keywords.get_for_photo(pid)
    kid = keywords[0]['id']

    client.delete(f'/api/photos/{pid}/keywords/{kid}')

    history = db.edit_history.list_recent()
    assert len(history) == 1
    assert history[0]['action_type'] == 'keyword_remove'


def test_edit_history_recorded_on_batch_rating(app_and_db):
    """Batch rating records a single grouped entry in edit_history."""
    app, db = app_and_db
    client = app.test_client()
    photos = db.photos.list_page()
    pids = [p['id'] for p in photos[:2]]

    client.post('/api/batch/rating', json={'photo_ids': pids, 'rating': 4})

    history = db.edit_history.list_recent()
    assert len(history) == 1
    assert history[0]['is_batch'] == 1
    assert history[0]['item_count'] == 2


def test_undo_api_uses_db(app_and_db):
    """POST /api/undo restores from DB-backed edit history."""
    app, db = app_and_db
    client = app.test_client()
    photos = db.photos.list_page()
    pid = photos[0]['id']
    original_rating = photos[0]['rating']

    client.post(f'/api/photos/{pid}/rating', json={'rating': 5})
    assert db.photos.get(pid)['rating'] == 5

    resp = client.post('/api/undo')
    assert resp.status_code == 200
    assert db.photos.get(pid)['rating'] == original_rating
    assert len(db.edit_history.list_recent()) == 0


def test_undo_status_uses_db(app_and_db):
    """GET /api/undo/status reflects DB state."""
    app, db = app_and_db
    client = app.test_client()

    resp = client.get('/api/undo/status')
    assert resp.get_json()['available'] is False

    photos = db.photos.list_page()
    client.post(f'/api/photos/{photos[0]["id"]}/rating', json={'rating': 5})

    resp = client.get('/api/undo/status')
    data = resp.get_json()
    assert data['available'] is True
    assert data['count'] == 1


def test_edit_history_api(app_and_db):
    """GET /api/edit-history returns paginated history."""
    app, db = app_and_db
    client = app.test_client()
    photos = db.photos.list_page()
    pid = photos[0]['id']

    client.post(f'/api/photos/{pid}/rating', json={'rating': 1})
    client.post(f'/api/photos/{pid}/rating', json={'rating': 2})

    resp = client.get('/api/edit-history')
    assert resp.status_code == 200
    data = resp.get_json()
    assert len(data) == 2
    assert data[0]['new_value'] == '2'  # most recent first


# -- History tracking for predictions, culling, labeling, species, discard --


def test_accept_prediction_records_history(app_and_db):
    """Accepting a prediction records prediction_accept in edit history."""
    app, db = app_and_db
    client = app.test_client()
    photos = db.photos.list_page()
    pid = photos[0]['id']

    det_ids = db.detections.save(pid, [
        {"box": {"x": 0.1, "y": 0.1, "w": 0.3, "h": 0.4}, "confidence": 0.9, "category": "animal"}
    ], detector_model="MDV6")
    db.predictions.add(det_ids[0], 'Blue Jay', 0.95, 'test-model')
    db.commit()
    preds = db.predictions.get_rows(photo_ids=[pid])
    pred_id = preds[0]['id']

    resp = client.post(f'/api/predictions/{pred_id}/accept')
    assert resp.status_code == 200

    history = db.edit_history.list_recent()
    assert len(history) == 1
    assert history[0]['action_type'] == 'prediction_accept'
    assert 'Blue Jay' in history[0]['description']


def test_accept_prediction_undo_restores_status(app_and_db):
    """Undoing an accepted prediction restores keyword, pending changes, and prediction status."""
    app, db = app_and_db
    client = app.test_client()
    photos = db.photos.list_page()
    pid = photos[0]['id']

    det_ids = db.detections.save(pid, [
        {"box": {"x": 0.1, "y": 0.1, "w": 0.3, "h": 0.4}, "confidence": 0.9, "category": "animal"}
    ], detector_model="MDV6")
    db.predictions.add(det_ids[0], 'Blue Jay', 0.95, 'test-model')
    db.commit()
    pred = db.predictions.get_rows(photo_ids=[pid])[0]
    pred_id = pred['id']

    # Accept
    resp = client.post(f'/api/predictions/{pred_id}/accept')
    assert resp.status_code == 200

    # Verify accepted state (review status lives in prediction_review per workspace)
    ws_id = db.catalog_key
    assert db.predictions.get_review_status(pred_id, ws_id) == 'accepted'
    kws = {k['name'] for k in db.photo_keywords.get_for_photo(pid)}
    assert 'Blue Jay' in kws

    # Undo
    resp = client.post('/api/undo')
    assert resp.status_code == 200

    # Prediction status restored to pending
    assert db.predictions.get_review_status(pred_id, ws_id) == 'pending'

    # Keyword removed
    kws = {k['name'] for k in db.photo_keywords.get_for_photo(pid)}
    assert 'Blue Jay' not in kws

    # Pending keyword change removed
    changes = db.pending_changes.list_all()
    assert not any(c['change_type'] == 'keyword_add' and c['value'] == 'Blue Jay' for c in changes)


def test_reject_prediction_records_history(app_and_db):
    """New rejection history reverses and replays the exact prediction status."""
    app, db = app_and_db
    client = app.test_client()
    photos = db.photos.list_page()
    pid = photos[0]['id']

    det_ids = db.detections.save(pid, [{"box": {"x": 0.1, "y": 0.1, "w": 0.3, "h": 0.4}, "confidence": 0.9, "category": "animal"}], detector_model="MDV6")
    db.predictions.add(det_ids[0], 'House Sparrow', 0.60, 'test-model')
    db.commit()
    preds = db.predictions.get_rows(photo_ids=[pid])
    pred_id = preds[0]['id']

    resp = client.post(f'/api/predictions/{pred_id}/reject')
    assert resp.status_code == 200

    history = db.edit_history.list_recent()
    assert len(history) == 1
    assert history[0]['action_type'] == 'prediction_status'
    assert 'House Sparrow' in history[0]['description']

    assert db.predictions.current_status(pred_id) == 'rejected'
    assert client.post('/api/undo').status_code == 200
    assert db.predictions.current_status(pred_id) == 'pending'
    assert client.post('/api/redo').status_code == 200
    assert db.predictions.current_status(pred_id) == 'rejected'


def test_prediction_group_apply_records_history(app_and_db):
    """One group Apply records its decisions and tags together."""
    app, db = app_and_db
    client = app.test_client()
    photos = db.photos.list_page()
    pids = [p['id'] for p in photos[:3]]

    resp = client.post('/api/predictions/group/apply',
                       json={'picks': [pids[0], pids[1]],
                             'rejects': [pids[2]],
                             'species': 'Northern Cardinal'})
    assert resp.status_code == 200

    history = db.edit_history.list_recent()
    assert [(h["action_type"], h["item_count"]) for h in history] == [("prediction_group", 3)]
    assert client.post("/api/undo").json["flags_changed"] is True
    for pid in pids:
        assert db.photos.get(pid)["flag"] == "none"
        assert "Northern Cardinal" not in {k["name"] for k in db.photo_keywords.get_for_photo(pid)}
    assert client.post("/api/redo").json["flags_changed"] is True
    assert [db.photos.get(pid)["flag"] for pid in pids] == ["flagged", "flagged", "rejected"]


def test_culling_apply_records_history(app_and_db):
    """Culling apply records flag changes in edit history."""
    app, db = app_and_db
    client = app.test_client()
    photos = db.photos.list_page()
    pids = [p['id'] for p in photos[:3]]

    resp = client.post('/api/culling/apply',
                       json={'keepers': [pids[0]], 'rejects': [pids[1], pids[2]]})
    assert resp.status_code == 200

    history = db.edit_history.list_recent()
    assert len(history) == 1
    assert history[0]['action_type'] == 'flag'
    assert history[0]['is_batch'] == 1
    assert history[0]['item_count'] == 3


def test_culling_apply_undo_restores_flags(app_and_db):
    """Undoing culling restores original flag values."""
    app, db = app_and_db
    client = app.test_client()
    photos = db.photos.list_page()
    pid = photos[0]['id']
    original_flag = photos[0]['flag'] or 'none'

    client.post('/api/culling/apply', json={'keepers': [pid], 'rejects': []})
    assert db.photos.get(pid)['flag'] == 'flagged'

    resp = client.post('/api/undo')
    assert resp.status_code == 200
    assert (db.photos.get(pid)['flag'] or 'none') == original_flag


def test_culling_apply_unflag_clears_previous_flag(app_and_db):
    """Moving an applied photo back to Review clears its saved flag."""
    app, db = app_and_db
    client = app.test_client()
    photos = db.photos.list_page()
    pid = photos[0]['id']

    client.post('/api/culling/apply', json={'keepers': [pid], 'rejects': []})
    assert db.photos.get(pid)['flag'] == 'flagged'

    resp = client.post('/api/culling/apply',
                       json={'keepers': [], 'rejects': [], 'unflag': [pid]})
    assert resp.status_code == 200
    assert resp.get_json()['cleared'] == 1
    assert (db.photos.get(pid)['flag'] or 'none') == 'none'

    history = db.edit_history.list_recent()
    assert history[0]['action_type'] == 'flag'
    assert 'cleared 1' in history[0]['description']


def test_culling_apply_unflag_undo_restores_flag(app_and_db):
    """Undo puts back the flag a Review decision cleared."""
    app, db = app_and_db
    client = app.test_client()
    pid = db.photos.list_page()[0]['id']

    client.post('/api/culling/apply', json={'keepers': [pid], 'rejects': []})
    client.post('/api/culling/apply',
                json={'keepers': [], 'rejects': [], 'unflag': [pid]})
    assert (db.photos.get(pid)['flag'] or 'none') == 'none'

    resp = client.post('/api/undo')
    assert resp.status_code == 200
    assert db.photos.get(pid)['flag'] == 'flagged'


def test_culling_apply_unflag_records_explicit_review_even_when_already_clear(app_and_db):
    """Explicit Review on an already-``none`` photo is still a recorded decision.

    The Cull UI only sends such a photo in ``unflag`` when the photographer
    picked Review on purpose, so the server publishes attribution and an
    edit-history row: a later ranking job must not replace the explicit
    choice, and the user can Undo back to the unattributed state.
    """
    app, db = app_and_db
    client = app.test_client()
    pid = db.photos.list_page()[0]['id']
    assert (db.photos.get(pid)['flag'] or 'none') == 'none'

    resp = client.post('/api/culling/apply',
                       json={'keepers': [], 'rejects': [], 'unflag': [pid]})
    assert resp.status_code == 200
    assert resp.get_json()['cleared'] == 0
    state = db.photo_review.culling_flag_states([pid])[pid]
    assert state['confirmed_flag'] == 'none'
    history = db.edit_history.list_recent()
    assert len(history) == 1
    assert history[0]['action_type'] == 'flag'
    assert history[0]['new_value'] == 'culling_apply'


def test_culling_apply_rejects_non_list_ids(app_and_db):
    """A malformed body is a 400, not a 500 from list concatenation."""
    app, _db = app_and_db
    client = app.test_client()

    resp = client.post('/api/culling/apply',
                       json={'keepers': 'all', 'rejects': []})
    assert resp.status_code == 400
    assert 'keepers' in resp.get_json()['error']

    resp = client.post('/api/culling/apply',
                       json={'keepers': [], 'rejects': [], 'unflag': 7})
    assert resp.status_code == 400
    assert 'unflag' in resp.get_json()['error']


def test_culling_apply_rejects_overlapping_action_lists(app_and_db):
    """A photo can't be requested for two conflicting flag values at once."""
    app, db = app_and_db
    client = app.test_client()
    photos = db.photos.list_page()
    pids = [p['id'] for p in photos[:3]]

    # keepers ∩ rejects
    resp = client.post('/api/culling/apply',
                       json={'keepers': [pids[0]], 'rejects': [pids[0]]})
    assert resp.status_code == 400
    assert 'keepers' in resp.get_json()['error']
    assert 'rejects' in resp.get_json()['error']

    # keepers ∩ unflag
    resp = client.post('/api/culling/apply',
                       json={'keepers': [pids[1]], 'rejects': [],
                             'unflag': [pids[1]]})
    assert resp.status_code == 400
    assert 'unflag' in resp.get_json()['error']

    # rejects ∩ unflag
    resp = client.post('/api/culling/apply',
                       json={'keepers': [], 'rejects': [pids[2]],
                             'unflag': [pids[2]]})
    assert resp.status_code == 400
    assert 'unflag' in resp.get_json()['error']

    # Nothing was mutated for any of the three requests.
    for pid in pids:
        assert (db.photos.get(pid)['flag'] or 'none') == 'none'
    assert db.edit_history.list_recent() == []


def test_encounter_species_records_history(app_and_db):
    """Confirming encounter species records keyword_add in edit history."""
    app, db = app_and_db
    client = app.test_client()
    photos = db.photos.list_page()
    pids = [p['id'] for p in photos[:2]]

    resp = client.post('/api/encounters/species',
                       json={'species': 'Red-tailed Hawk', 'photo_ids': pids})
    assert resp.status_code == 200

    history = db.edit_history.list_recent()
    assert len(history) == 1
    assert history[0]['action_type'] == 'keyword_add'
    assert 'Red-tailed Hawk' in history[0]['description']


def test_sync_discard_records_history(app_and_db):
    """Discarding pending changes records discard in edit history."""
    app, db = app_and_db
    client = app.test_client()
    photos = db.photos.list_page()
    pid = photos[0]['id']

    db.pending_changes.queue(pid, 'rating', '5')
    db.commit()
    changes = db.pending_changes.list_all()
    change_ids = [c['id'] for c in changes]

    resp = client.post('/api/sync/discard', json={'change_ids': change_ids})
    assert resp.status_code == 200

    history = db.edit_history.list_recent()
    assert len(history) == 1
    assert history[0]['action_type'] == 'discard'
    assert db.pending_changes.list_all() == []


def test_sync_discard_all_rejects_stale_preview_revision(app_and_db):
    """Discard All never removes changes that appeared after the review."""
    app, db = app_and_db
    photos = db.photos.list_page()[:2]
    db.pending_changes.queue(photos[0]["id"], "rating", "3")
    db.commit()
    client = app.test_client()
    revision = client.get("/api/sync/preview").get_json()["revision"]

    db.pending_changes.queue(photos[1]["id"], "rating", "4")
    db.commit()
    response = client.post(
        "/api/sync/discard",
        json={"discard_all": True, "revision": revision},
    )

    assert response.status_code == 409
    assert response.get_json()["code"] == "sync_preview_changed"
    assert len(db.pending_changes.list_all()) == 2


def test_sync_discard_all_uses_reviewed_revision(app_and_db):
    """A current reviewed revision atomically clears the whole workspace."""
    app, db = app_and_db
    photos = db.photos.list_page()[:2]
    db.pending_changes.queue(photos[0]["id"], "rating", "3")
    db.commit()
    db.pending_changes.queue(photos[1]["id"], "rating", "4")
    db.commit()
    client = app.test_client()
    revision = client.get("/api/sync/preview").get_json()["revision"]

    response = client.post(
        "/api/sync/discard",
        json={"discard_all": True, "revision": revision},
    )

    assert response.status_code == 200
    assert response.get_json()["discarded"] == 2
    assert db.pending_changes.list_all() == []


@pytest.mark.parametrize('action', ['prediction_reject', 'discard'])
def test_undo_skips_non_undoable_entries(app_and_db, action):
    """Undo skips incomplete legacy rejection and audit-only discard entries."""
    app, db = app_and_db
    client = app.test_client()
    photos = db.photos.list_page()
    pid = photos[0]['id']

    # Create an undoable edit (rating change)
    original_rating = db.photos.get(pid)['rating']
    client.post(f'/api/photos/{pid}/rating', json={'rating': 5})
    assert db.photos.get(pid)['rating'] == 5

    # Legacy rejection rows lack prediction IDs; discarded work is audit-only.
    db.record_edit(action, 'Legacy audit action', '', [
        {'photo_id': pid, 'old_value': '', 'new_value': ''},
    ])
    db.commit()

    # The legacy audit entry is newer than the rating.
    history = db.edit_history.list_recent()
    assert len(history) == 2

    # Undo skips the audit entry and restores the rating.
    resp = client.post('/api/undo')
    assert resp.status_code == 200
    assert db.photos.get(pid)['rating'] == original_rating

    # The audit entry stays in history while the rating is marked undone.
    history = db.edit_history.list_recent()
    assert len(history) == 1
    assert history[0]['action_type'] == action


@pytest.mark.parametrize('action', ['prediction_reject', 'discard'])
def test_undo_status_skips_non_undoable(app_and_db, action):
    """Undo status reports the next undoable entry, not a non-undoable one."""
    app, db = app_and_db
    client = app.test_client()
    photos = db.photos.list_page()
    pid = photos[0]['id']

    # Create an undoable edit
    client.post(f'/api/photos/{pid}/rating', json={'rating': 5})

    # Legacy rejection rows lack prediction IDs; discarded work is audit-only.
    db.record_edit(action, 'Legacy audit action', '', [
        {'photo_id': pid, 'old_value': '', 'new_value': ''},
    ])
    db.commit()

    # Undo status should show the rating edit, not the reject
    resp = client.get('/api/undo/status')
    data = resp.get_json()
    assert data['available'] is True
    assert 'rating' in data['description'].lower()
    assert data['count'] == 1  # only 1 undoable entry


@pytest.mark.parametrize('action', ['prediction_reject', 'discard'])
def test_undo_nothing_when_only_non_undoable(app_and_db, action):
    """Undo returns error when only non-undoable entries exist."""
    app, db = app_and_db
    client = app.test_client()
    photos = db.photos.list_page()
    pid = photos[0]['id']

    # Legacy rejection rows lack prediction IDs; discarded work is audit-only.
    db.record_edit(action, 'Legacy audit action', '', [
        {'photo_id': pid, 'old_value': '', 'new_value': ''},
    ])
    db.commit()

    resp = client.post('/api/undo')
    assert resp.status_code == 400  # "nothing to undo"

    resp = client.get('/api/undo/status')
    assert resp.get_json()['available'] is False


# -- Undo coverage for individual action types --


def test_undo_flag_restores_original(app_and_db):
    """Undoing a flag change restores the photo's original flag value."""
    app, db = app_and_db
    client = app.test_client()
    photos = db.photos.list_page()
    pid = photos[0]['id']
    original_flag = photos[0]['flag'] or 'none'

    client.post(f'/api/photos/{pid}/flag', json={'flag': 'flagged'})
    assert db.photos.get(pid)['flag'] == 'flagged'

    resp = client.post('/api/undo')
    assert resp.status_code == 200
    assert (db.photos.get(pid)['flag'] or 'none') == original_flag


def test_undo_keyword_add_removes_keyword(app_and_db):
    """Undoing a keyword addition removes the keyword and clears pending change."""
    app, db = app_and_db
    client = app.test_client()
    photos = db.photos.list_page()
    pid = photos[0]['id']

    client.post(f'/api/photos/{pid}/keywords', json={'name': 'Heron'})
    kw_names = {k['name'] for k in db.photo_keywords.get_for_photo(pid)}
    assert 'Heron' in kw_names

    resp = client.post('/api/undo')
    assert resp.status_code == 200

    kw_names = {k['name'] for k in db.photo_keywords.get_for_photo(pid)}
    assert 'Heron' not in kw_names

    changes = db.pending_changes.list_all()
    assert not any(c['change_type'] == 'keyword_add' and c['value'] == 'Heron' for c in changes)


# -- Undo coverage for batch operations --


def test_undo_batch_rating_restores_all_photos(app_and_db):
    """Undoing a batch rating restores each photo's original rating."""
    app, db = app_and_db
    client = app.test_client()
    photos = db.photos.list_page()
    pids = [p['id'] for p in photos[:3]]
    originals = {p['id']: p['rating'] for p in photos[:3]}

    client.post('/api/batch/rating', json={'photo_ids': pids, 'rating': 1})
    for pid in pids:
        assert db.photos.get(pid)['rating'] == 1

    resp = client.post('/api/undo')
    assert resp.status_code == 200

    for pid in pids:
        assert db.photos.get(pid)['rating'] == originals[pid]


def test_undo_batch_flag_restores_all_photos(app_and_db):
    """Undoing a batch flag restores each photo's original flag."""
    app, db = app_and_db
    client = app.test_client()
    photos = db.photos.list_page()
    pids = [p['id'] for p in photos[:3]]
    originals = {p['id']: (p['flag'] or 'none') for p in photos[:3]}

    client.post('/api/batch/flag', json={'photo_ids': pids, 'flag': 'rejected'})
    for pid in pids:
        assert db.photos.get(pid)['flag'] == 'rejected'

    resp = client.post('/api/undo')
    assert resp.status_code == 200

    for pid in pids:
        assert (db.photos.get(pid)['flag'] or 'none') == originals[pid]


def test_redo_batch_flag_restores_per_photo_flag_values(app_and_db):
    """Redoing a batch flag action uses per-item values, not the action summary."""
    app, db = app_and_db
    client = app.test_client()
    photos = db.photos.list_page()
    pids = [p['id'] for p in photos[:3]]

    resp = client.post('/api/culling/apply',
                       json={'keepers': [pids[0]], 'rejects': [pids[1], pids[2]]})
    assert resp.status_code == 200

    resp = client.post('/api/undo')
    assert resp.status_code == 200
    resp = client.post('/api/redo')
    assert resp.status_code == 200

    assert db.photos.get(pids[0])['flag'] == 'flagged'
    assert db.photos.get(pids[1])['flag'] == 'rejected'
    assert db.photos.get(pids[2])['flag'] == 'rejected'

    queued = {
        c['photo_id']: c['value']
        for c in db.pending_changes.list_all()
        if c['change_type'] == 'flag' and c['photo_id'] in pids
    }
    assert queued == {
        pids[0]: 'flagged',
        pids[1]: 'rejected',
        pids[2]: 'rejected',
    }


def test_undo_batch_keyword_add_removes_from_all_photos(app_and_db):
    """Undoing a batch keyword add removes the keyword from every photo."""
    app, db = app_and_db
    client = app.test_client()
    photos = db.photos.list_page()
    pids = [p['id'] for p in photos[:3]]

    client.post('/api/batch/keyword', json={'photo_ids': pids, 'name': 'Owl'})
    for pid in pids:
        assert 'Owl' in {k['name'] for k in db.photo_keywords.get_for_photo(pid)}

    resp = client.post('/api/undo')
    assert resp.status_code == 200

    for pid in pids:
        assert 'Owl' not in {k['name'] for k in db.photo_keywords.get_for_photo(pid)}

    changes = db.pending_changes.list_all()
    assert not any(c['change_type'] == 'keyword_add' and c['value'] == 'Owl' for c in changes)


# -- Sequential undo --


def test_multiple_sequential_undos(app_and_db):
    """Multiple undos in sequence each reverse the correct action."""
    app, db = app_and_db
    client = app.test_client()
    photos = db.photos.list_page()
    pid = photos[0]['id']
    original_rating = photos[0]['rating']
    original_flag = photos[0]['flag'] or 'none'

    # Action 1: change rating
    client.post(f'/api/photos/{pid}/rating', json={'rating': 2})
    # Action 2: change flag
    client.post(f'/api/photos/{pid}/flag', json={'flag': 'rejected'})
    # Action 3: add keyword
    client.post(f'/api/photos/{pid}/keywords', json={'name': 'Finch'})

    assert len(db.edit_history.list_recent()) == 3

    # Undo 3: keyword add reversed
    resp = client.post('/api/undo')
    assert resp.status_code == 200
    assert 'Finch' not in {k['name'] for k in db.photo_keywords.get_for_photo(pid)}

    # Undo 2: flag reversed
    resp = client.post('/api/undo')
    assert resp.status_code == 200
    assert (db.photos.get(pid)['flag'] or 'none') == original_flag

    # Undo 1: rating reversed
    resp = client.post('/api/undo')
    assert resp.status_code == 200
    assert db.photos.get(pid)['rating'] == original_rating

    # Nothing left
    resp = client.post('/api/undo')
    assert resp.status_code == 400


# -- Pruning --


def test_history_pruning_respects_max(app_and_db):
    """Old history entries are pruned when exceeding max_edit_history."""
    app, db = app_and_db
    client = app.test_client()
    photos = db.photos.list_page()
    pid = photos[0]['id']

    import config as cfg
    cfg.set('max_edit_history', 3)

    # Create 5 edits — only the newest 3 should survive
    for r in range(5):
        client.post(f'/api/photos/{pid}/rating', json={'rating': r})

    history = db.edit_history.list_recent(limit=100)
    assert len(history) == 3
    # Most recent should be the last rating set
    assert history[0]['new_value'] == '4'


# -- Workspace isolation --


def test_set_edit_recipe_removes_regeneration_sidecar(app_and_db, tmp_path):
    """A recipe edit must clear ``<pid>_regen.jpg`` too.

    When the default thumbnail can't be unlinked (Windows lock,
    antivirus, permissions blip), ``serve_thumbnail`` falls back to a
    ``<pid>_regen.jpg`` sidecar. Editing the recipe without also
    invalidating the sidecar leaves it carrying the pre-edit pixels:
    the freshness gate compares against the unchanged source mtime and
    re-serves the sidecar indefinitely. The invalidation must sweep the
    sidecar the same way it sweeps ``<pid>.jpg``.
    """
    app, db = app_and_db
    photos = db.photos.list_page()
    pid = photos[0]['id']
    thumb_dir = app.config["THUMB_CACHE_DIR"]

    # Simulate the state after serve_thumbnail regenerated to a sidecar
    # because the default was locked.
    sidecar = os.path.join(thumb_dir, f"{pid}_regen.jpg")
    with open(sidecar, "wb") as fh:
        fh.write(b"pre-edit sidecar pixels")
    raw_sidecar = os.path.join(thumb_dir, f"{pid}_raw_regen.jpg")
    with open(raw_sidecar, "wb") as fh:
        fh.write(b"pre-edit paired sidecar")

    client = app.test_client()
    resp = client.post(
        f"/api/photos/{pid}/edit-recipe",
        json={"recipe": {"exposure": 0.5}},
    )

    assert resp.status_code == 200
    assert not os.path.exists(sidecar), (
        f"{pid}_regen.jpg survived the recipe-edit invalidation; if "
        "the default thumbnail is locked, the next request would "
        "keep serving pre-edit pixels through the sidecar path"
    )
    assert not os.path.exists(raw_sidecar), (
        f"{pid}_raw_regen.jpg survived the recipe-edit invalidation; "
        "paired-source sidecars need the same sweep as the default"
    )


def test_save_edit_recipe_checks_the_expected_recipe(app_and_db):
    """A caller that says which edit it saw never overwrites another one."""
    app, db = app_and_db
    client = app.test_client()
    pid = db.photos.list_page()[0]["id"]
    url = f"/api/photos/{pid}/edit-recipe"
    recipe = {"adjustments": {"exposure": 0.5}}

    saved = client.put(url, json={"recipe": recipe, "expected_recipe": None})
    assert saved.status_code == 200
    stale = client.put(url, json={"recipe": {"rotation": 90}, "expected_recipe": None})
    assert stale.status_code == 409 and stale.get_json()["code"] == "edit_recipe_changed"
    assert db.get_photo_edit_recipe(pid) == saved.get_json()["recipe"]
    # An equivalent spelling of the stored recipe matches it.
    assert client.put(url, json={"recipe": {"rotation": 90}, "expected_recipe": recipe}).status_code == 200
    # Callers that do not say, such as the editor, are unaffected.
    assert client.put(url, json={"recipe": recipe}).status_code == 200
    assert client.put(url, json={"recipe": recipe, "expected_recipe": {"rotation": 45}}).status_code == 400
    assert client.put(url, json={"recipe": recipe, "source": "x" * 61}).status_code == 400


def test_subject_crop_uses_the_upright_frame(app_and_db):
    """A portrait photo stores sensor axes; its crop must use display ones."""
    import json as json_module

    app, db = app_and_db
    client = app.test_client()
    pid = db.photos.list_page()[0]["id"]
    db.conn.execute("UPDATE photos SET width = 6000, height = 4000, exif_data = ? WHERE id = ?",
                    (json_module.dumps({"EXIF": {"Orientation": 6}}), pid))
    db.detections.save(pid, [{"box": {"x": .4, "y": .4, "w": .12, "h": .12}, "confidence": .9,
                              "category": "animal"}], detector_model="MDV6")
    db.commit()
    data = client.get(f"/api/photos/{pid}/subject-crop?margin=0").get_json()
    assert data["subject_pixels"] == [480, 720] and data["aspect"] == "4:5"
    assert client.get(f"/api/photos/{pid}/subject-crop?margin=-1").status_code == 400
    assert client.get("/api/photos/999999/subject-crop").status_code == 404


def _enable_location_keyword_writes(db):
    """Turn on location keyword writes for the active workspace."""
    import config as cfg

    config = cfg.load()
    config["write_location_keywords_to_xmp"] = True
    cfg.save(config)


def _assign_location(db, photo_id, chain):
    """Link ``photo_id`` to a fresh location keyword chain; returns the leaf id."""
    parent_id = None
    for name in chain:
        parent_id = db.conn.execute(
            "INSERT INTO keywords (name, parent_id, type) VALUES (?, ?, 'location')",
            (name, parent_id),
        ).lastrowid
    db.conn.commit()
    db.set_photo_location(photo_id, parent_id)
    db.commit()
    return parent_id


def test_sync_preview_names_the_location_keyword_it_will_write(client_with_photo):
    """The review says which keyword the sidecar is about to gain."""
    app, db, photo_id = client_with_photo
    _enable_location_keyword_writes(db)
    _assign_location(db, photo_id, ["United States", "California", "Kumeyaay Lake"])
    db.pending_changes.queue(photo_id, "location", "effective")
    db.commit()

    payload = app.test_client().get("/api/sync/preview").get_json()

    assert payload["location_keyword_sync_enabled"] is True
    change = payload["photos"][0]["changes"][0]
    assert change["creates_xmp_sidecar"] is True
    assert change["presentation"]["field"] == "Location"
    assert change["presentation"]["after_detail"].endswith(
        "writes the keyword United States|California|Kumeyaay Lake"
    )


def test_sync_preview_reports_a_location_keyword_already_in_xmp(client_with_photo):
    """A sidecar that already carries the place is not promised a rewrite."""
    import os

    from xmp import SidecarEditor

    app, db, photo_id = client_with_photo
    _enable_location_keyword_writes(db)
    _assign_location(db, photo_id, ["France", "Pont de Gau"])
    db.pending_changes.queue(photo_id, "location", "effective")
    db.commit()

    photo = db.photos.get(photo_id)
    folder = db.folders.get(photo["folder_id"])["path"]
    editor = SidecarEditor(os.path.join(folder, "test.xmp"))
    editor.set_location_keywords(["France", "Pont de Gau"])
    editor.commit()

    payload = app.test_client().get("/api/sync/preview").get_json()

    change = payload["photos"][0]["changes"][0]
    assert change["presentation"]["after_detail"].endswith(
        "XMP already lists the keyword France|Pont de Gau"
    )
    assert change["creates_xmp_sidecar"] is True


def test_sync_preview_reports_a_normalized_hierarchy_variant_as_already_listed(
    client_with_photo,
):
    """A sidecar spelling that differs only in case matches the writer.

    ``set_location_keywords`` treats a normalized hierarchy variant as
    already present and skips the keyword insert. The preview used to
    do an exact string check and would tell the reviewer the sync is
    about to write the canonical keyword even though the writer would
    make no keyword mutation on that photo.
    """
    import os

    from xmp import LOCATION_KEYWORDS_MARKER, SidecarEditor, write_sidecar

    app, db, photo_id = client_with_photo
    _enable_location_keyword_writes(db)
    _assign_location(db, photo_id, ["France", "Camargue", "Pont de Gau"])
    db.pending_changes.queue(photo_id, "location", "effective")
    db.commit()

    photo = db.photos.get(photo_id)
    folder = db.folders.get(photo["folder_id"])["path"]
    xmp_path = os.path.join(folder, "test.xmp")
    # Simulate a sidecar where Vireo previously wrote the location but the
    # user (or Lightroom) later rewrote the hierarchy in a different case.
    write_sidecar(
        xmp_path,
        flat_keywords={"Pont de Gau"},
        hierarchical_keywords={"france|camargue|pont de gau"},
    )
    editor = SidecarEditor(xmp_path)
    desc = editor.document.description()
    desc.set(LOCATION_KEYWORDS_MARKER, "France|Camargue|Pont de Gau")
    editor.document.dirty = True
    editor.commit()

    payload = app.test_client().get("/api/sync/preview").get_json()

    change = payload["photos"][0]["changes"][0]
    assert change["presentation"]["after_detail"].endswith(
        "XMP already lists the keyword France|Camargue|Pont de Gau"
    )


def test_sync_preview_reports_removing_location_keywords_when_disabled(
    client_with_photo,
):
    """With the setting off, the review says the written keywords come out."""
    import os

    from xmp import SidecarEditor

    app, db, photo_id = client_with_photo
    _assign_location(db, photo_id, ["France", "Pont de Gau"])
    db.pending_changes.queue(photo_id, "location", "effective")
    db.commit()

    photo = db.photos.get(photo_id)
    folder = db.folders.get(photo["folder_id"])["path"]
    editor = SidecarEditor(os.path.join(folder, "test.xmp"))
    editor.set_location_keywords(["France", "Pont de Gau"])
    editor.commit()

    payload = app.test_client().get("/api/sync/preview").get_json()

    assert payload["location_keyword_sync_enabled"] is False
    change = payload["photos"][0]["changes"][0]
    assert change["presentation"]["after_detail"].endswith(
        "removes the keyword France|Pont de Gau Vireo wrote; "
        "writing location keywords to XMP is turned off"
    )


def test_queue_location_writes_route(client_with_photo):
    """The backfill queues one location change per located photo."""
    app, db, photo_id = client_with_photo
    _enable_location_keyword_writes(db)
    _assign_location(db, photo_id, ["United States", "Kumeyaay Lake"])
    client = app.test_client()

    status = client.get("/api/sync/location-writes").get_json()
    assert status == {
        "photos_with_location": 1,
        "already_queued": 0,
        "location_sync_enabled": False,
        "location_keyword_sync_enabled": True,
    }

    result = client.post("/api/sync/location-writes").get_json()
    assert result == {
        "ok": True, "photos": 1, "queued": 1, "already_queued": 0,
    }
    assert [c["change_type"] for c in db.pending_changes.list_all()] == ["location"]

    assert client.get("/api/sync/location-writes").get_json()[
        "already_queued"
    ] == 1
    assert client.post("/api/sync/location-writes").get_json()["queued"] == 0


def test_disabling_location_keywords_globally_queues_cleanup(client_with_photo):
    """Flipping the setting off through /api/config queues a cleanup pass.

    Regression: after a successful location-keyword sync, the ``location``
    pending row is gone. Toggling the setting off through the config
    endpoint used to leave those sidecars untouched forever -- the sync
    only walks queued rows, and the config write didn't enqueue any.
    """
    app, db, photo_id = client_with_photo
    _enable_location_keyword_writes(db)
    _assign_location(db, photo_id, ["United States", "Kumeyaay Lake"])
    # Clear anything the assignment queued so the transition is the only
    # source of the location row we assert on.
    _drop_all_pending(db)

    client = app.test_client()
    resp = client.post(
        "/api/config", json={"write_location_keywords_to_xmp": False},
    )
    assert resp.status_code == 200

    assert [c["change_type"] for c in db.pending_changes.list_all()] == ["location"]


def test_disabling_location_keywords_via_settings_patch_queues_cleanup(
    client_with_photo,
):
    """Same transition through /api/settings/global (per-key PATCH)."""
    app, db, photo_id = client_with_photo
    _enable_location_keyword_writes(db)
    _assign_location(db, photo_id, ["United States", "Kumeyaay Lake"])
    _drop_all_pending(db)

    client = app.test_client()
    resp = client.patch(
        "/api/settings/global",
        json={"key": "write_location_keywords_to_xmp", "value": False},
    )
    assert resp.status_code == 200

    assert [c["change_type"] for c in db.pending_changes.list_all()] == ["location"]


def test_disabling_location_keywords_via_workspace_override_queues_cleanup(
    client_with_photo,
):
    """A workspace override that flips off queues cleanup for just that workspace."""
    app, db, photo_id = client_with_photo
    _enable_location_keyword_writes(db)  # global on
    _assign_location(db, photo_id, ["United States", "Kumeyaay Lake"])
    _drop_all_pending(db)

    client = app.test_client()
    resp = client.patch(
        "/api/settings/catalog",
        json={"key": "write_location_keywords_to_xmp", "value": False},
    )
    assert resp.status_code == 200

    assert [c["change_type"] for c in db.pending_changes.list_all()] == ["location"]


def _fail_location_cleanup_queue(monkeypatch):
    """Make queueing the location-keyword cleanup fail like a locked catalog."""
    import sqlite3

    def _raise(_db):
        raise sqlite3.OperationalError("database is locked")

    monkeypatch.setattr(
        photo_locations, "queue_location_changes_for_tagged_photos", _raise,
    )


def _turn_location_keywords_off(client, route):
    """Turn location keyword writes off through one of the settings routes."""
    key = "write_location_keywords_to_xmp"
    if route == "global_patch":
        return client.patch(
            "/api/settings/global", json={"key": key, "value": False},
        )
    if route == "global_delete":
        return client.delete(f"/api/settings/global/{key}", json={})
    if route == "config_post":
        return client.post("/api/config", json={key: False})
    if route == "import":
        return client.post(
            "/api/settings/import", json={"json": json.dumps({key: False})},
        )
    if route == "workspace_patch":
        return client.patch(
            "/api/settings/catalog", json={"key": key, "value": False},
        )
    raise AssertionError(route)


_LOCATION_OFF_ROUTES = [
    "global_patch", "global_delete", "config_post", "import", "workspace_patch",
]


@pytest.mark.parametrize("route", _LOCATION_OFF_ROUTES)
def test_failed_location_keyword_cleanup_is_reported_in_save_response(
    client_with_photo, monkeypatch, route,
):
    """A cleanup that could not be queued is a warning on a successful save.

    Regression: the cleanup's failure was only logged, so the Settings page
    reported a plain success while the keywords Vireo wrote stayed in the
    sidecars. The save itself still succeeds, but the response says what
    failed and what it means for the sidecars.
    """
    import config as cfg

    app, db, photo_id = client_with_photo
    _enable_location_keyword_writes(db)
    _assign_location(db, photo_id, ["United States", "Kumeyaay Lake"])
    _drop_all_pending(db)
    _fail_location_cleanup_queue(monkeypatch)

    resp = _turn_location_keywords_off(app.test_client(), route)

    assert resp.status_code == 200
    body = resp.get_json()
    assert body["ok"] is True
    warning = body["warning"]
    assert "could not queue" in warning
    assert "XMP sidecars" in warning
    assert "Queue location writes" in warning
    assert db.pending_changes.list_all() == []
    assert db.get_effective_config(cfg.load())[
        "write_location_keywords_to_xmp"
    ] is False


def test_failed_cleanup_on_catalog_override_reset_is_reported(
    client_with_photo, monkeypatch,
):
    """Resetting a catalog override that was keeping writes on warns too."""
    app, db, photo_id = client_with_photo
    client = app.test_client()
    key = "write_location_keywords_to_xmp"
    assert client.patch(
        "/api/settings/catalog", json={"key": key, "value": True},
    ).status_code == 200
    _assign_location(db, photo_id, ["United States", "Kumeyaay Lake"])
    _drop_all_pending(db)
    _fail_location_cleanup_queue(monkeypatch)

    resp = client.delete(f"/api/settings/catalog/{key}")

    assert resp.status_code == 200
    body = resp.get_json()
    assert body["ok"] is True
    assert "Queue location writes" in body["warning"]


@pytest.mark.parametrize("route", _LOCATION_OFF_ROUTES)
def test_successful_location_keyword_cleanup_has_no_warning(
    client_with_photo, route,
):
    """A cleanup that queued normally keeps the old response shape."""
    app, db, photo_id = client_with_photo
    _enable_location_keyword_writes(db)
    _assign_location(db, photo_id, ["United States", "Kumeyaay Lake"])
    _drop_all_pending(db)

    resp = _turn_location_keywords_off(app.test_client(), route)

    assert resp.status_code == 200
    assert "warning" not in resp.get_json()
    assert [c["change_type"] for c in db.pending_changes.list_all()] == ["location"]


def test_enabling_location_keywords_does_not_queue_cleanup(client_with_photo):
    """The False → True direction is a no-op for the cleanup helper.

    Guards against a helper that would queue on any change of the setting
    -- turning writes on is what the backfill button is for, not the
    setting flip.
    """
    app, db, photo_id = client_with_photo
    _assign_location(db, photo_id, ["United States", "Kumeyaay Lake"])
    _drop_all_pending(db)

    client = app.test_client()
    resp = client.post(
        "/api/config", json={"write_location_keywords_to_xmp": True},
    )
    assert resp.status_code == 200
    assert db.pending_changes.list_all() == []


def _drop_all_pending(db):
    """Remove every pending row so a later assertion sees only new inserts."""
    db.conn.execute("DELETE FROM pending_changes")
    db.conn.commit()


def test_renaming_a_location_leaf_queues_a_location_change(client_with_photo):
    """Renaming a leaf location keyword requeues its tagged photos.

    Regression: ``api_update_keyword`` used to queue only ``keyword_remove``
    and ``keyword_add`` on a rename, so the sidecar's flat ``dc:subject``
    was rewritten but its ``lr:hierarchicalSubject`` and
    ``vireo:locationKeywords`` marker kept pointing at the old leaf. The
    hierarchy in Lightroom stayed stale until another edit re-queued the
    location.
    """
    app, db, photo_id = client_with_photo
    _enable_location_keyword_writes(db)
    leaf_id = _assign_location(db, photo_id, ["France", "OldParis"])
    _drop_all_pending(db)

    client = app.test_client()
    resp = client.put(
        f"/api/keywords/{leaf_id}", json={"name": "NewParis"},
    )
    assert resp.status_code == 200

    queued = [
        (c["photo_id"], c["change_type"]) for c in db.pending_changes.list_all()
    ]
    assert (photo_id, "location") in queued


def test_renaming_a_location_ancestor_queues_descendant_photos(
    client_with_photo,
):
    """A rename of an ancestor requeues photos tagged with descendant leaves.

    No photo is tagged with the ancestor directly, so the existing
    ``keyword_remove``/``keyword_add`` snapshot iterates an empty list --
    the hierarchy in the sidecar keeps the old ancestor name forever
    without an explicit ``location`` change queued for the descendant leaf.
    """
    app, db, photo_id = client_with_photo
    _enable_location_keyword_writes(db)
    # Build France|Paris and remember France's id for the rename.
    france_id = db.conn.execute(
        "INSERT INTO keywords (name, parent_id, type) VALUES ('France', NULL, 'location')"
    ).lastrowid
    paris_id = db.conn.execute(
        "INSERT INTO keywords (name, parent_id, type) VALUES ('Paris', ?, 'location')",
        (france_id,),
    ).lastrowid
    db.conn.commit()
    db.set_photo_location(photo_id, paris_id)
    db.commit()
    _drop_all_pending(db)

    client = app.test_client()
    resp = client.put(
        f"/api/keywords/{france_id}",
        json={"name": "République Française"},
    )
    assert resp.status_code == 200

    queued = [
        (c["photo_id"], c["change_type"]) for c in db.pending_changes.list_all()
    ]
    assert (photo_id, "location") in queued


def test_renaming_a_non_location_keyword_does_not_queue_location(
    client_with_photo,
):
    """A rename of an ordinary keyword must not touch the location queue.

    Guards against a helper that would queue on any keyword rename -- the
    sidecar location marker and hierarchy are unaffected when the renamed
    keyword is not a ``type='location'`` row (or an ancestor of one).
    """
    app, db, photo_id = client_with_photo
    _enable_location_keyword_writes(db)
    kw_id = db.keywords.add("SomeSpecies", is_species=True)
    keyword_tagging.tag_photo(db, photo_id, kw_id)
    db.commit()
    _drop_all_pending(db)

    client = app.test_client()
    resp = client.put(
        f"/api/keywords/{kw_id}", json={"name": "OtherSpecies"},
    )
    assert resp.status_code == 200

    change_types = {c["change_type"] for c in db.pending_changes.list_all()}
    assert "location" not in change_types


def test_sync_preview_says_marker_only_when_the_keyword_is_already_gone(
    client_with_photo,
):
    """A keyword deleted in Lightroom is not promised a second removal."""
    import os

    from xmp import SidecarEditor, remove_keywords

    app, db, photo_id = client_with_photo
    _assign_location(db, photo_id, ["France", "Pont de Gau"])
    db.pending_changes.queue(photo_id, "location", "effective")
    db.commit()

    photo = db.photos.get(photo_id)
    folder = db.folders.get(photo["folder_id"])["path"]
    xmp_path = os.path.join(folder, "test.xmp")
    editor = SidecarEditor(xmp_path)
    editor.set_location_keywords(["France", "Pont de Gau"])
    editor.commit()
    # Someone removed the keyword in Lightroom; Vireo's marker survives.
    remove_keywords(xmp_path, {"Pont de Gau"})

    payload = app.test_client().get("/api/sync/preview").get_json()

    change = payload["photos"][0]["changes"][0]
    assert change["presentation"]["after_detail"].endswith(
        "clears the location-keyword marker Vireo left in XMP; "
        "writing location keywords to XMP is turned off"
    )


def test_renaming_a_location_leaf_skips_keyword_remove_and_keyword_add(
    client_with_photo,
):
    """A location-to-location rename must not queue keyword_remove/keyword_add.

    Regression: if the API queues an ordinary ``keyword_add`` for the new
    leaf, it lands in ``dc:subject`` BEFORE ``set_location_keywords()``
    runs during the sync. The writer then sees the leaf as pre-existing
    (``existed_flat=True``) and claims only hierarchical ownership. Later
    clearing the location strips just the hierarchy, leaving the renamed
    flat leaf orphaned in XMP indefinitely. The queued ``location``
    change alone drives both flat and hierarchical writes with full
    ownership, so keyword_remove/keyword_add on the same photo would
    only interfere.
    """
    app, db, photo_id = client_with_photo
    _enable_location_keyword_writes(db)
    leaf_id = _assign_location(db, photo_id, ["France", "OldParis"])
    _drop_all_pending(db)

    client = app.test_client()
    resp = client.put(
        f"/api/keywords/{leaf_id}", json={"name": "NewParis"},
    )
    assert resp.status_code == 200

    change_types = [c["change_type"] for c in db.pending_changes.list_all()]
    assert change_types == ["location"]


def test_renaming_a_location_leaf_queues_keyword_requeue_when_setting_off(
    client_with_photo,
):
    """With location keyword writes off, a rename still needs keyword_remove/add.

    Regression: the location-to-location rename branch unconditionally
    skipped ``keyword_remove`` + ``keyword_add``, relying on
    ``set_location_keywords()`` at sync time to rewrite the flat leaf.
    When ``write_location_keywords_to_xmp`` is off, that writer never
    runs -- a pre-existing flat XMP keyword under the OLD name (from a
    manual entry or an earlier period when the setting was on) would
    stay behind forever. The fallback queues the ordinary keyword
    changes so XMP still gets the rename.
    """
    app, db, photo_id = client_with_photo
    # Setting stays at its default (off).
    leaf_id = _assign_location(db, photo_id, ["France", "OldParis"])
    _drop_all_pending(db)

    client = app.test_client()
    resp = client.put(
        f"/api/keywords/{leaf_id}", json={"name": "NewParis"},
    )
    assert resp.status_code == 200

    queued = [
        (c["change_type"], c["value"])
        for c in db.pending_changes.list_all()
    ]
    assert ("keyword_remove", "OldParis") in queued
    assert ("keyword_add", "NewParis") in queued
    assert ("location", "effective") in queued


def test_retyping_a_location_to_general_queues_keyword_add(client_with_photo):
    """A same-name location→general retype must queue keyword_add.

    Regression: a location→general retype without a name change queues a
    ``location`` change but the name-change block queues no
    ``keyword_add``. sync_to_xmp() resolves no location path (the
    keyword is no longer typed ``location``) and
    ``remove_vireo_location_keywords()`` strips the marker-owned flat
    leaf. The photo remains tagged with the newly ``general`` keyword
    in the DB, so an ordinary ``keyword_add`` is what keeps the flat
    leaf in ``dc:subject`` after the marker cleanup.
    """
    app, db, photo_id = client_with_photo
    _enable_location_keyword_writes(db)
    leaf_id = _assign_location(db, photo_id, ["France", "Paris"])
    _drop_all_pending(db)

    client = app.test_client()
    resp = client.put(
        f"/api/keywords/{leaf_id}", json={"type": "general"},
    )
    assert resp.status_code == 200

    queued = [
        (c["change_type"], c["value"])
        for c in db.pending_changes.list_all()
    ]
    assert ("keyword_add", "Paris") in queued
    assert ("location", "effective") in queued


def test_deleting_a_location_ancestor_queues_descendant_photos(
    client_with_photo,
):
    """A delete of a location ancestor queues its descendant-tagged photos.

    Regression: no photo is tagged with the ancestor directly, so the
    existing ``affected`` snapshot iterates an empty list, no
    ``keyword_remove`` reaches the sidecar, and the descendant leaf's
    ``lr:hierarchicalSubject`` entry keeps the deleted ancestor name
    forever. Snapshot the descendant-tagged photos and queue a
    ``location`` change so the next sync rewrites the hierarchy under
    the surviving ancestor chain.
    """
    app, db, photo_id = client_with_photo
    _enable_location_keyword_writes(db)
    france_id = db.conn.execute(
        "INSERT INTO keywords (name, parent_id, type) VALUES ('France', NULL, 'location')"
    ).lastrowid
    paris_id = db.conn.execute(
        "INSERT INTO keywords (name, parent_id, type) VALUES ('Paris', ?, 'location')",
        (france_id,),
    ).lastrowid
    db.conn.commit()
    db.set_photo_location(photo_id, paris_id)
    db.commit()
    _drop_all_pending(db)

    client = app.test_client()
    resp = client.delete(f"/api/keywords/{france_id}")
    assert resp.status_code == 200

    queued = [
        (c["photo_id"], c["change_type"]) for c in db.pending_changes.list_all()
    ]
    assert (photo_id, "location") in queued


def test_removing_a_location_tag_queues_a_location_change(client_with_photo):
    """DELETE /api/photos/<id>/keywords/<kid> requeues a location cleanup.

    Regression: ``api_remove_keyword`` queued only ``keyword_remove`` for a
    ``type='location'`` tag, so the generic remover stripped the flat and
    hierarchical entries but left ``vireo:locationKeywords`` and its
    ownership claim in the sidecar. If the user later recreated the
    keyword in Lightroom and assigned another location in Vireo,
    ``set_location_keywords`` would then delete the user's new entry
    under the stale marker's ownership.
    """
    app, db, photo_id = client_with_photo
    _enable_location_keyword_writes(db)
    leaf_id = _assign_location(db, photo_id, ["France", "Paris"])
    _drop_all_pending(db)

    client = app.test_client()
    resp = client.delete(f"/api/photos/{photo_id}/keywords/{leaf_id}")
    assert resp.status_code == 200

    queued = [
        (c["photo_id"], c["change_type"]) for c in db.pending_changes.list_all()
    ]
    assert (photo_id, "location") in queued


def test_removing_a_non_location_tag_does_not_queue_a_location_change(
    client_with_photo,
):
    """Guards the remove-tag fix from over-queueing.

    Removing an ordinary keyword tag must not touch the location queue --
    it does not affect ``vireo:locationKeywords`` at all.
    """
    app, db, photo_id = client_with_photo
    _enable_location_keyword_writes(db)
    kw_id = db.keywords.add("SomeSpecies", is_species=True)
    keyword_tagging.tag_photo(db, photo_id, kw_id)
    db.commit()
    _drop_all_pending(db)

    client = app.test_client()
    resp = client.delete(f"/api/photos/{photo_id}/keywords/{kw_id}")
    assert resp.status_code == 200

    change_types = {c["change_type"] for c in db.pending_changes.list_all()}
    assert "location" not in change_types


def test_batch_removing_a_location_tag_queues_a_location_change(client_with_photo):
    """The batch remove endpoint has the same marker-cleanup responsibility.

    ``POST /api/batch/keyword-remove`` also strips a ``type='location'``
    tag through ``keyword_remove`` and must queue a ``location`` change
    per affected photo, otherwise the sidecar marker outlives the tag.
    """
    app, db, photo_id = client_with_photo
    _enable_location_keyword_writes(db)
    leaf_id = _assign_location(db, photo_id, ["France", "Nice"])
    _drop_all_pending(db)

    client = app.test_client()
    resp = client.post(
        "/api/batch/keyword-remove",
        json={"photo_ids": [photo_id], "keyword_id": leaf_id},
    )
    assert resp.status_code == 200

    queued = [
        (c["photo_id"], c["change_type"]) for c in db.pending_changes.list_all()
    ]
    assert (photo_id, "location") in queued


def test_sync_review_waits_for_active_workspace_job(app_and_db, monkeypatch):
    app, db = app_and_db
    job = {"id": "sync-test", "type": "sync", "status": "running",
           "workspace_id": db._ws_id(),
           "progress": {"current": 20, "total": 100, "synced": 19, "failed": 1, "checkpoint": 2}}
    monkeypatch.setattr(app._job_runner, "list_jobs", lambda: [job])
    client = app.test_client()
    status = client.get('/api/sync/status').get_json()
    assert status["active_job"]["progress"] == job["progress"]
    response = client.get('/api/sync/preview?limit=25')
    assert response.status_code == 409
    assert response.get_json()["code"] == "sync_in_progress"

    # Another workspace's sync must not hide this workspace's review.
    job["workspace_id"] += 1000
    assert client.get('/api/sync/status').get_json()["active_job"] is None
    assert client.get('/api/sync/preview?limit=25').status_code == 200
    job["workspace_id"] = db._ws_id()
    job["status"] = "completed"
    assert client.get('/api/sync/status').get_json()["active_job"] is None
    assert client.get('/api/sync/preview?limit=25').status_code == 200


def _local_only_recipe(subject_exposure):
    """A recipe whose only edit lives in the mask-weighted ``local`` section."""
    return {
        "local": {
            "mask": {"ref": "a1b2c3d4e5f6", "source_digest": "sha1:0011223344556677"},
            "regions": [
                {"region": "subject", "adjustments": {"exposure": subject_exposure}},
            ],
        },
    }


def test_render_key_fingerprints_the_whole_recipe():
    """``render_key`` must change whenever the rendered pixels would.

    It is the only cache-busting signal a browser gets for a thumbnail:
    ``serve_thumbnail`` answers ``Cache-Control: public, max-age=86400``, so
    deleting the server-side render on save is invisible to a cache that never
    revalidates. The client used to build this fingerprint from a hand-listed
    subset of recipe fields that omitted ``local``, which left the grid showing
    pre-edit pixels for a day after a mask-based adjustment.
    """
    import image_edits
    from photo_payload import render_key_for_recipe

    # The default RAW look changes without a recipe, so even a no-op recipe
    # has a versioned URL. Canonically equivalent no-op recipes share it.
    key = f"m{image_edits.EDIT_MATH_VERSION}"
    assert render_key_for_recipe(None) == key
    assert render_key_for_recipe({}) == key
    assert render_key_for_recipe({"version": 1}) == key
    assert render_key_for_recipe({"rotation": 0, "flip": {}}) == key

    local_a = render_key_for_recipe(_local_only_recipe(1.0))
    local_b = render_key_for_recipe(_local_only_recipe(-2.0))
    assert local_a and local_b
    assert local_a != local_b, (
        "two different local-only recipes fingerprint identically; the grid "
        "would keep serving the first one's cached thumbnail"
    )

    # Same again on top of identical global adjustments — the shape that made
    # the subset fingerprint look like it worked.
    mixed_a = render_key_for_recipe(
        {"adjustments": {"exposure": 0.5}, **_local_only_recipe(1.0)},
    )
    mixed_b = render_key_for_recipe(
        {"adjustments": {"exposure": 0.5}, **_local_only_recipe(-2.0)},
    )
    assert mixed_a != mixed_b

    # Content, not key order, decides the fingerprint.
    assert render_key_for_recipe(
        {"adjustments": {"exposure": 0.5, "shadows": 20.0}},
    ) == render_key_for_recipe(
        {"adjustments": {"shadows": 20.0, "exposure": 0.5}},
    )

    # A rendering-math bump invalidates every edited render, exactly as it
    # does for the server-side caches keyed on the same constant.
    assert local_a.endswith(f".m{image_edits.EDIT_MATH_VERSION}")


def test_photo_payloads_carry_render_key(app_and_db):
    """Every payload a thumbnail URL is built from ships the fingerprint.

    Browse builds `/thumbnails/<id>.jpg?er=<render_key>` from the photo dict,
    so a payload that omits the key sends the browser back to the bare URL it
    already has cached.
    """
    app, db = app_and_db
    pid = db.photos.list_page()[0]["id"]
    client = app.test_client()

    def keys_for(recipe):
        db.set_photo_edit_recipe(pid, recipe)
        db.commit()
        detail = client.get(f"/api/photos/{pid}").get_json()
        listing = client.get("/api/photos").get_json()
        query = client.post(
            "/api/photos/query", json={"rules": None, "per_page": 200},
        ).get_json()
        found = {"detail": detail["render_key"]}
        for label, payload in (("listing", listing), ("query", query)):
            match = [p for p in payload["photos"] if p["id"] == pid]
            assert match, f"photo {pid} missing from /api/photos{label}"
            assert "render_key" in match[0], (
                f"{label} payload has no render_key; thumbnail URLs built "
                "from it cannot bust the browser cache after an edit"
            )
            found[label] = match[0]["render_key"]
        return found

    unedited = keys_for(None)
    from image_edits import EDIT_MATH_VERSION
    assert set(unedited.values()) == {f"m{EDIT_MATH_VERSION}"}

    first = keys_for(_local_only_recipe(1.0))
    assert all(first.values()), f"local-only edit produced no render key: {first}"
    assert len(set(first.values())) == 1, (
        f"payloads disagree on the render key: {first}"
    )

    second = keys_for(_local_only_recipe(-2.0))
    assert len(set(second.values())) == 1
    assert second["detail"] != first["detail"], (
        "changing only the local section left the render key unchanged"
    )


def test_xmp_review_scopes_pages_writes_and_discard(app_and_db):
    from services.sync_scope import StaleReview
    from sync import sync_to_xmp

    app, db = app_and_db
    client = app.test_client()
    photos = db.photos.list_page()[:3]
    pids = [p["id"] for p in photos]
    collection = db.collections.add_import("Winter walk", pids[:2])
    for pid in pids:
        db.pending_changes.queue(pid, "rating", "3")
    db.commit()
    scope = f"import:{collection}"
    folder = f"folder:{photos[0]['folder_id']}"
    choices = client.get("/api/sync/status?include_scopes=1").get_json()["scopes"]
    assert {scope, folder} <= {item["value"] for item in choices}
    url = "/api/sync/preview?limit=1&scope=" + scope
    page = client.get(url).get_json()
    assert page["total_photos"] == 2 and page["change_type_counts"] == {"rating": 2}
    revision = page["revision"]
    last = client.get(url + "&offset=1&revision=" + revision).get_json()
    assert {page["photos"][0]["photo_id"], last["photos"][0]["photo_id"]} == set(pids[:2])
    assert not last["has_more"]
    assert client.get(f"/api/sync/preview?scope={folder}&revision={revision}").status_code == 409
    folder_data = client.get("/api/sync/preview?scope=" + folder).get_json()
    assert {p["photo_id"] for p in folder_data["photos"]} == {
        p["id"] for p in photos if p["folder_id"] == photos[0]["folder_id"]
    }
    changes = {r["photo_id"]: r["id"] for r in db.pending_changes.list_all()}
    guard = dict(scope=scope, revision=revision)
    for endpoint in ("/api/jobs/sync", "/api/sync/discard"):
        assert client.post(endpoint, json=dict(**guard, change_ids=[changes[pids[2]]])).status_code == 409
        assert client.post(endpoint, json=guard).status_code == 400
    assert client.post("/api/sync/discard", json=dict(**guard, discard_all=True)).status_code == 400
    assert client.post("/api/sync/discard", json=dict(**guard, change_ids=[changes[pids[0]]])).status_code == 200
    # The preview was valid at submission, but a change disappeared before the worker got its turn.
    with pytest.raises(StaleReview):
        sync_to_xmp(db, **guard, change_ids=[changes[pids[1]]])
    assert {r["photo_id"] for r in db.pending_changes.list_all()} == set(pids[1:])


@pytest.mark.parametrize("scope", ["", "folder:0", "import:-2", "import:999999", "all", "folder:9223372036854775808"])
def test_bad_sync_scope_never_falls_back_to_entire_library(app_and_db, scope):
    app, db = app_and_db
    db.pending_changes.queue(db.photos.list_page()[0]["id"], "rating", "3")
    db.commit()
    assert app.test_client().get("/api/sync/preview", query_string={"scope": scope}).status_code == 400
