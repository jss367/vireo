"""The catalog is a union of grants, never all photos in every referenced folder."""

import contextlib
import sqlite3
import time

import pytest
from repositories.audit_coverage import RULES
from services import photo_ingest, workspace_folders
from services.photo_review import PhotoReviewService


def view(**kw):
    return {"version": 1, "source": {"kind": "library"}, **kw}


@pytest.fixture
def shared(app_and_db):
    app, db = app_and_db
    owner = db.catalog_key
    folder = workspace_folders.add_folder(db, "/extras", name="Extras", link_to_workspace=False)
    photo, sibling = [
        photo_ingest.add_photo(
            db,
            folder_id=folder,
            filename=name,
            extension=".jpg",
            file_size=1,
            file_mtime=1,
            timestamp="2026-02-04T01:00:00",
        )
        for name in ("remote.jpg", "hidden.jpg")
    ]
    with db.transaction():
        db.photo_visibility.grant(owner, [1, photo])
        db.conn.execute("INSERT INTO library_origins VALUES (?, 'First set', '{}')", (owner,))
        db.conn.executemany("INSERT INTO library_origin_members VALUES (?,?)", [(owner,i) for i in (1,2,3)])
        db.conn.execute("UPDATE folders SET status='missing' WHERE id=?", (folder,))
    return app.test_client(), db, owner, photo, sibling


def post(client, **opts):
    result = client.post("/api/library/resolve", json=opts)
    assert result.status_code == 200, result.get_json()
    return result.get_json()


def test_library_reject_filters_follow_live_attribution_across_pages_and_undo(shared):
    client, db, _, remote, _ = shared
    review = PhotoReviewService(db)
    review.set_flag(1, "rejected")
    review.set_flag(2, "rejected", source="Assistant", reason="Soft focus")
    review.set_flag(3, "none")
    # An older catalog flag has no known author.
    with db.transaction():
        db.photo_review.set_flag(remote, "rejected")

    def status(value, op="is"):
        return view(rules=[{"field": "rejection_status", "op": op, "value": value}])

    def matches(scope):
        return set(post(client, view=scope, ids_only=True)["ids"])

    all_rejects = view(rules=[{"field": "flag", "op": "is", "value": "rejected"}])
    assert matches(all_rejects) == {1, 2, remote}
    assert matches(status("confirmed")) == {1}
    assert matches(status(["suggested"], "in")) == {2, remote}
    assert matches(status(["confirmed", "suggested"], "not_in")) == matches(view()) - {1, 2, remote}
    assert matches(status("confirmed", "is not")) == matches(view()) - {1}
    for stacks in (False, True):
        cards = post(client, view=all_rejects, stacks=stacks)["photos"]
        assert {p["id"]: p["rejection_status"] for p in cards} == {1: "confirmed", 2: "suggested", remote: "suggested"}
    page = post(client, view=status("suggested"), size=1, page=2)
    assert page["total"] == 2 and len(page["photos"]) == 1
    assert page["photos"][0]["rejection_status"] == "suggested"
    details = post(client, view=view(), photo_id=2)
    assert details["rejection_status"] == "suggested" and details["flag_note"]["source"] == "Assistant"
    inspector = client.post("/api/library/inspector", json=dict(view=view(), selection=[1, 2])).get_json()
    assert inspector["rejection_statuses"] == ["confirmed", "suggested"]

    # Accepting a suggestion changes the attribution even though the raw flag stays the same.
    body = dict(view=status("suggested"), selection=[2], action="flag")
    token = client.post("/api/library/preview", json=body).get_json()["token"]
    assert client.post("/api/batch/flag", json={"library_manifest": token, "flag": "rejected"}).status_code == 200
    assert matches(status("confirmed")) == {1, 2}
    assert matches(status("suggested")) == {remote}
    assert post(client, view=view(), photo_id=2)["rejection_status"] == "confirmed"
    assert client.post("/api/undo").status_code == 200
    assert matches(status("suggested")) == {2, remote}
    assert client.post("/api/redo").status_code == 200
    assert matches(status("confirmed")) == {1, 2}


def test_browse_activity_tracks_committed_edits_without_imports(shared):
    client, db, *_ = shared

    def activity():
        return client.get("/api/library/views?activity=1").get_json()

    grid = post(client, view=view(), tool="browse")
    before = activity()
    assert before["catalog_revision"] and before["catalog_revision"] == grid["catalog_revision"]
    with db.transaction():
        db.photo_review.set_rating(1, 5)
        assert activity() == before
    after = activity()
    assert after["latest"] == before["latest"]
    assert after["catalog_revision"] != before["catalog_revision"]
    assert post(client, view=view(), tool="browse")["catalog_revision"] == after["catalog_revision"]


def test_calendar_respects_the_whole_scope_and_excludes_invalid_dates(shared):
    client, db, _, remote, _ = shared
    with db.transaction():
        db.conn.execute("UPDATE photos SET timestamp='2026-02-30' WHERE id=1")
        db.conn.execute("UPDATE photos SET timestamp='2026-02-04' WHERE id IN (2,3)")
    selected = view(rules=[{"field": "photo_ids", "value": [1, 2, remote]}])
    assert post(client, view=selected, calendar=True)["days"] == {"2026-02-04": 2}
    assert post(client, view=view(), calendar=True)["days"] == {"2026-02-04": 3}
    with db.transaction():
        db.conn.execute("UPDATE photos SET timestamp='0000-02-04' WHERE id=2")
    charts = post(client, view=selected, dashboard_coverage=True)["charts"]
    assert charts["photos_by_month"] == [{"month": "2026-02", "count": 1}]


def test_date_coverage_follows_current_dates_and_filtered_photo_counts(shared):
    client, db, _, remote, _ = shared
    with db.transaction():
        db.conn.execute("UPDATE photos SET timestamp='2026-02-04T00:10:00+10:00' WHERE id IN (1,2)")
        db.conn.execute("UPDATE photos SET timestamp='2026-02-06' WHERE id=3")
        coverage = db.audit.coverage
        coverage.start()
        for name in RULES:
            coverage.stage(name, None)
            for pid, stamp in [(1, "2026-12-02T19:00:00"), (3, "2026-12-26T18:00:00")]:
                db.conn.execute("""
                    INSERT INTO photo_audit_checks SELECT id, '', ?, ?, ?, evidence, settings
                    FROM audit_targets WHERE id=?
                """, (name, len(RULES[name]), stamp, pid))

    def navigate(scope):
        response = client.post("/api/library/navigation", json=dict(view=scope, section="dates"))
        return {r["id"]: (r["count"], r["audited"], r["last_audit"]) for r in response.json["nodes"]}

    nodes = navigate(view())
    assert nodes["2026-02-04"] == (3, 1, "2026-12-02")
    assert nodes["2026-02-06"] == (1, 1, "2026-12-26")
    assert nodes["2026"] == nodes["2026-02"] == (4, 2, "2026-12-26")
    selected = view(rules=[{"field": "photo_ids", "value": [1, 3]}])
    assert navigate(selected)["2026"] == (2, 2, "2026-12-26")
    with db.transaction():
        db.conn.execute("UPDATE photos SET timestamp='2026-02-06' WHERE id=1")
    assert navigate(view())["2026-02-04"] == (2, 0, None)
    assert post(client, view=selected, calendar=True) == {
        "days": {"2026-02-06": 2},
        "audits": {"2026-02-06": {"audited": 0, "last_audit": "2026-12-26"}},
    }


def test_detection_overlays_require_matching_thumbnail_geometry(shared):
    client, db, _, remote, _ = shared
    with db.transaction():
        db.edits.set_photo_recipe(1, {"rotation": 90})
        db.edits.set_photo_recipe(2, {"crop": {"x": 0, "y": 0, "w": 0.5, "h": 0.5}})
        db.edits.set_photo_recipe(3, {"adjustments": {"exposure": 1}})
    assert all("detections" not in p for p in post(client, view=view())["photos"])
    cards = {p["id"]: p for p in post(client, view=view(), detections=True)["photos"]}
    assert "detections" in cards[3]
    assert all("detections" not in cards[pid] for pid in (1, 2, remote))


def test_card_place_tags_are_independent_of_coordinates(shared):
    client, db, _, _, _ = shared
    with db.transaction():
        db.set_photo_location(1, db.get_or_create_text_location("Meadow Trail"))
        db.conn.execute("UPDATE photos SET latitude = 12, longitude = 34 WHERE id = 2")

    cards = {p["id"]: p for p in post(client, view=view())["photos"]}
    assert cards[1]["location_name"] == "Meadow Trail"
    assert cards[1]["location_status"] == "none"
    assert cards[2]["location_name"] is None
    assert cards[2]["location_status"] == "exif"

    assert client.post("/api/config", json={"browse_card_fields": ["location_status"]}).status_code == 200
    cards = post(client, view=view())["photos"]
    assert all("location_name" not in card for card in cards)


def test_preparation_confirmation_requires_the_entire_visible_selection(shared):
    client, db, owner, photo, _ = shared
    ids = [1, photo]
    options = dict(view=view(), browse_rules=True, selection=ids)
    assert "preparation_token" not in post(client, **options)
    token = post(client, **options, prepare=True)["preparation_token"]
    path = "/api/jobs/prepare-full-resolution"
    assert client.post(path, json=dict(photo_ids=[1], preparation_token=token)).status_code == 409
    with db.transaction():
        db.photo_visibility.revoke_grants(owner, [photo])
    assert client.post(path, json=dict(photo_ids=ids, preparation_token=token)).status_code == 409


def test_library_and_imported_snapshot_are_distinct(shared):
    client, db, owner, photo, sibling = shared
    data = post(client, view=view())
    assert {p["id"] for p in data["photos"]} == {1, 2, 3, photo}
    assert (data["total"], data["available"], data["offline"]) == (4, 3, 1)
    assert post(client, view=view(), photo_id=photo)["status"] == "missing"
    restricted = view(source={"kind": "imported", "id": owner})
    assert post(client, view=restricted)["total"] == 3
    assert client.get(f"/api/photos/{photo}").status_code == 200
    assert client.post("/api/library/resolve", json=dict(view=restricted, photo_id=photo)).status_code == 400
    catalog = db.library.catalog()
    assert client.get(f"/api/library/media/{catalog}/{sibling}/thumbnail").status_code == 404
    assert client.get(f"/api/library/media/{catalog}/{sibling}/original").status_code == 404
    assert db.catalog_key == owner
    narrowed = view(choices={"dates": {"op": "under", "id": "2026"}})
    assert post(client, view=narrowed, stacks=True)["photos"][0]["id"] == photo
    assert post(client, view=view(rules=[{"field": "metadata", "op": "contains", "value": "remote"}]))["total"] == 1
    for section in ("species", "dates", "places", "folders"):
        data = client.post("/api/library/navigation", json=dict(view=narrowed, section=section)).get_json()
        if section == "folders":
            assert sum(f["total"] for f in data["folders"]) == 1, data
        else:
            assert data["total"] == (4 if section == "dates" else 1)


@pytest.mark.parametrize("setting, sizes", [(0, []), (1280, [1280, 2560, 3840]), (3840, [3840])])
def test_library_preview_uses_classic_fit_sizes(shared, setting, sizes):
    client, db, owner, _, _ = shared
    db.catalog_settings.update(owner, config_overrides={"preview_max_size": setting})
    db.commit()
    assert post(client, view=view(), photo_id=1)["preview_sizes"] == sizes


def test_library_preview_checks_access_even_for_cached_photos(shared, tmp_path):
    from PIL import Image

    client, db, owner, photo, sibling = shared
    catalog = db.library.catalog()
    previews = tmp_path / "previews"
    previews.mkdir(exist_ok=True)
    for pid in (photo, sibling):
        path = previews / f"{pid}_1920.jpg"
        Image.new("RGB", (1920, 1080)).save(path)
        with db.transaction():
            db.caches.preview_insert(pid, 1920, path.stat().st_size)

    url = f"/api/library/media/{catalog}/{photo}/preview?size=1920"
    assert post(client, view=view(), photo_id=photo)["preview_sizes"] == [1920]
    assert client.get(url).data == (previews / f"{photo}_1920.jpg").read_bytes()
    # Classic Browse can read the granted photo, but never its sibling.
    assert client.get(f"/photos/{photo}/preview?size=1920").data == (previews / f"{photo}_1920.jpg").read_bytes()
    assert client.get(f"/photos/{sibling}/preview?size=1920").status_code == 404
    assert client.get(url.replace(catalog, "wrong")).status_code == 404
    assert client.get(f"/api/library/media/{catalog}/{sibling}/preview?size=1920").status_code == 404
    assert client.get(f"/api/library/media/{catalog}/{photo}/preview?size=444").status_code == 400
    assert client.get(f"/api/library/media/{catalog}/{photo}/preview?size=2560").status_code == 404
    assert db.catalog_key == owner
    with db.transaction():
        db.conn.execute("DELETE FROM workspace_photos WHERE photo_id=?", (photo,))
    assert client.get(url).status_code == 404


def test_library_preview_renders_and_reuses_a_granted_photo(shared, tmp_path):
    from PIL import Image

    client, db, _, photo, _ = shared
    Image.new("RGB", (3000, 2000)).save(tmp_path / "remote.jpg")
    with db.transaction():
        db.conn.execute("UPDATE folders SET path=?, status='ok' WHERE path='/extras'", (str(tmp_path),))
    assert post(client, view=view(), photo_id=photo)["preview_sizes"] == [1920, 2560, 3840]
    url = f"/api/library/media/{db.library.catalog()}/{photo}/preview?size=1920"
    response = client.get(url)
    assert response.status_code == 200
    path = tmp_path / "previews" / f"{photo}_1920.jpg"
    with Image.open(path) as preview:
        assert preview.size == (1920, 1280)
    assert db.caches.preview_get(photo, 1920)
    (tmp_path / "remote.jpg").unlink()
    assert client.get(url).data == response.data


def test_saved_views_revisions_and_snapshot(shared):
    client, db, _, photo, _ = shared
    catalog = client.get("/api/library/views").get_json()["catalog"]

    def edit(action, **kw):
        return client.post("/api/library/views", json=dict(action=action, catalog=catalog, **kw))

    created = edit("create", view=view(), name="All trips").get_json()
    ref = {"saved_id": created["id"], "revision": 1}
    fixed = edit("snapshot", **ref, name="Fixed").get_json()
    assert edit("pin", **ref).status_code == 200
    assert edit("rename", name="Stale", **ref).status_code == 400
    ref["revision"] = 2
    assert edit("duplicate", **ref, name="Copy").status_code == 200
    db.conn.execute("DELETE FROM workspace_photos WHERE photo_id=?", (photo,))
    db.commit()
    assert post(client, **ref)["total"] == 3
    photo_ingest.add_photo(db, folder_id=1, filename="new.jpg", extension=".jpg", file_size=10, file_mtime=2)
    db.commit()
    assert post(client, **ref)["total"] == 4
    assert post(client, saved_id=fixed["id"])["total"] == 3
    rules = post(client, saved_id=fixed["id"], browse_rules=True)["rules"]
    assert rules[0]["field"] == "photo_ids" and set(rules[0]["value"]) == {1, 2, 3}
    assert edit("delete", **ref).status_code == 200
    assert client.post("/api/library/resolve", json=dict(saved_id=ref["saved_id"])).status_code == 400
    assert edit("restore", saved_id=ref["saved_id"], revision=3).status_code == 200


def test_deleted_views_are_only_available_for_recovery_for_30_days(shared):
    client, db, *_ = shared
    url = "/api/library/views"
    catalog = db.library.catalog()

    def edit(action, **kw):
        return client.post(url, json=dict(action=action, catalog=catalog, **kw))

    live = edit("create", view=view(), name="Active").json["id"]
    first = edit("snapshot", view=view(), name="Snapshot").json["id"]
    second = edit("create", view=view(), name="Recent").json["id"]
    expired = edit("create", view=view(), name="Expired").json["id"]
    for key in (first, second, expired):
        assert edit("delete", saved_id=key, revision=1).status_code == 200
    now = time.time()
    day = 86400
    with db.transaction():
        db.conn.executemany("UPDATE library_views SET deleted=? WHERE id=?", [
            (now - 29 * day, first), (now - day, second), (now - 30 * day, expired),
        ])
    assert [r["id"] for r in client.get(url).json["saved"]] == [live]
    recovery = client.get(url + "?deleted=1").json
    assert recovery["catalog"] == catalog
    assert [r["id"] for r in recovery["deleted"]] == [second, first]
    snapshot = recovery["deleted"][1]
    assert snapshot["expires"] == now + day
    assert snapshot["snapshot"] == 1
    assert edit("restore", saved_id=expired, revision=2).status_code == 400
    assert edit("restore", saved_id=live, revision=1).status_code == 400
    assert edit("restore", saved_id=first, revision=1).status_code == 400
    assert edit("restore", saved_id=first, revision=snapshot["revision"]).status_code == 200
    assert post(client, saved_id=first)["total"] == post(client, saved_id=live)["total"]
    assert [r["id"] for r in client.get(url + "?deleted=1").json["deleted"]] == [second]
    with db.transaction():
        assert db.library.purge_expired_views(now) == 1
        assert db.library.purge_expired_views(now + day) == 0
    assert db.library.saved(first)["deleted"] is None


def test_live_view_tracks_label_edits_while_snapshot_keeps_original_photos(shared):
    client, db, _, _, _ = shared
    catalog = client.get("/api/library/views").get_json()["catalog"]
    db.photo_labels.set(1, "purple")
    db.commit()
    rule = {"field": "metadata", "op": "contains", "value": "purple"}
    live = client.post("/api/library/views", json={
        "action": "create", "catalog": catalog, "name": "Purple", "view": view(rules=[rule]),
    }).get_json()
    fixed = client.post("/api/library/views", json={
        "action": "snapshot", "catalog": catalog, "name": "Initial selection",
        "saved_id": live["id"], "revision": 1,
    }).get_json()

    def members(saved):
        return [p["id"] for p in post(client, saved_id=saved["id"])["photos"]]

    assert members(live) == members(fixed) == [1]
    db.photo_labels.remove(1)
    db.photo_labels.set(2, "purple")
    db.commit()
    assert members(live) == [2]
    assert members(fixed) == [1]
    assert post(client, view=view())["total"] == 4


def test_collection_with_navigation_rule_saves_as_view(shared):
    import json

    client, db, owner, photo, _ = shared
    rules = [{"field": "capture_period", "op": "under", "value": "2026", "workspace_id": owner}]
    cid = db.collections.add("Dated", json.dumps(rules))
    db.commit()
    members = db.collections.get_photo_ids(cid)
    assert [p["id"] for p in post(client, view=view(), collection_id=cid)["photos"]] == [photo]
    catalog = client.get("/api/library/views").get_json()["catalog"]
    saved = client.post("/api/library/views", json=dict(
        action="create", catalog=catalog, view=view(), collection_id=cid, name="Dated"))
    assert saved.status_code == 200, saved.get_json()
    assert [p["id"] for p in post(client, saved_id=saved.get_json()["id"])["photos"]] == [photo]
    assert json.loads(db.collections.get(cid)["rules"]) == rules
    assert db.collections.get_photo_ids(cid) == members
    foreign = [{**rules[0], "workspace_id": owner + 1}]
    other = db.collections.add("Foreign", json.dumps(foreign))
    db.commit()
    assert client.post("/api/library/resolve", json=dict(view=view(), collection_id=other)).status_code == 400


def test_saved_view_keeps_collection_model_and_review_filters(app_and_db):
    import json

    app, db = app_and_db
    client = app.test_client()
    rules = {"mode": "all", "rules": [
        {"field": "classifier_model", "op": "is", "value": "bioclip"},
        {"field": "prediction_status", "op": "is", "value": "reviewed"},
    ]}
    with db.transaction():
        for pid, model, status in [(1, "bioclip", "reviewed"), (2, "other", "reviewed"), (3, "bioclip", "pending")]:
            detection, = db.detections.save(
                pid, [{"box": {"x": 0.1, "y": 0.1, "w": 0.8, "h": 0.8}, "confidence": 0.95}], "MegaDetector",
            )
            db.predictions.add(detection, species="Cardinal", confidence=0.9, model=model, status=status)
        cid = db.collections.add("Reviewed predictions", json.dumps(rules))
    assert db.collections.get_photo_ids(cid) == [1]
    saved = client.post("/api/library/views", json={
        "action": "create", "catalog": db.library.catalog(), "name": "Reviewed", "view": view(), "collection_id": cid,
    })
    assert saved.status_code == 200, saved.get_json()
    reopened = post(client, saved_id=saved.get_json()["id"])
    assert reopened["view"]["rules"] == rules
    assert [photo["id"] for photo in reopened["photos"]] == [1]


def test_view_rules_read_catalog_color_labels(shared):
    client, db, owner, photo, _ = shared
    db.conn.execute("INSERT INTO photo_color_labels(photo_id, workspace_id, color) VALUES (?,?,?)",
                    (photo, owner, "purple"))
    db.commit()
    metadata = {"field": "metadata", "op": "contains", "value": "purple"}
    period = {"field": "capture_period", "op": "under", "value": "2026", "workspace_id": None}
    for rules in ([metadata], [metadata, period]):
        assert [p["id"] for p in post(client, view=view(rules=rules))["photos"]] == [photo], rules
    excluded = {**metadata, "op": "not_contains"}
    assert photo not in {p["id"] for p in post(client, view=view(rules=[excluded]))["photos"]}


@pytest.mark.parametrize(
    "raw",
    [
        {},
        view(source={"kind": "all"}),
        view(version=42),
        view(rules=[{"field": "imported_set", "value": True}]),
        view(rules=[{"field": "prediction_status", "value": "accepted"}]),
        view(choices={"dates": {"id": "2025-02-29", "op": "under"}}),
    ],
)
def test_bad_views_do_not_widen(app_and_db, raw):
    client = app_and_db[0].test_client()
    assert client.post("/api/library/resolve", json={"view": raw}).status_code == 400


@pytest.mark.parametrize(
    "tool", ["map", "dashboard", "keywords", "life-list", "highlights", "review", "cull"]
)
def test_each_tool_keeps_the_view(shared, tool):
    client, db, _, photo, _ = shared
    db.conn.execute("UPDATE photos SET latitude=1, longitude=2")
    db.commit()
    data = post(client, view=view(choices={"dates": {"op": "under", "id": "2026"}}), tool=tool)
    assert data["total"] == 1
    if tool == "map":
        assert [p["id"] for p in data["points"]] == [photo]
    if tool == "dashboard":
        assert [r["year"] for r in data["years"]] == ["2026"]
    if tool in ("review", "cull"):
        assert [p["id"] for p in data["photos"]] == [photo]


def test_freeze_and_check_action_targets(shared):
    from services import library_actions

    client, db, owner, _, _ = shared
    data = client.post("/api/library/preview", json={"view": view(), "action": "process"}).get_json()
    assert data["count"] == 3 and data["offline"] == 1 and "owner" not in data
    token = data["token"]
    photo_ingest.add_photo(db, folder_id=1, filename="later.jpg", extension=".jpg", file_size=9, file_mtime=1)
    db.commit()
    assert sorted(library_actions.verify(db, token, "process")[1]) == [1, 2, 3]
    assert client.post("/api/jobs/pipeline", json={"library_manifest": token, "photo_ids": [1]}).status_code == 409
    db.conn.execute("UPDATE photos SET file_size = 678 WHERE id=2")
    db.commit()
    with pytest.raises(ValueError, match="changed"):
        library_actions.verify(db, token, "process", worker=True)


def test_working_set_creation_is_retired(shared):
    client, db, owner, photo, sibling = shared
    resp = client.post("/api/library/preview", json=dict(action="working-set", view=view(), selection=[1, photo]))
    assert resp.status_code == 400
    assert client.post("/api/library/working-set", json={}).status_code == 404
    assert not db.library.contains(sibling)


def test_real_export_preflight_is_required_and_bound_to_settings(app_and_db, tmp_path):
    from PIL import Image
    from wait import wait_for_job_via_client

    app, db = app_and_db
    client = app.test_client()
    Image.new("RGB", (100, 100), "blue").save(tmp_path / "bird1.jpg")
    db.conn.execute("UPDATE folders SET path=? WHERE id=1", (str(tmp_path),))
    db.commit()
    data = client.post("/api/library/preview", json=dict(view=view(), selection=[1, 1], action="export")).get_json()
    assert data["count"] == 1
    body = {
        "library_manifest": data["token"],
        "destination": str(tmp_path / "out"),
        "metadata_fields": ["location"],
    }
    # A live preview never authorizes a job, even if its options are sent back verbatim.
    live = {**body, "preview_only": True, "list_files": False}
    summary = client.post("/api/jobs/export/preflight", json=live)
    assert summary.status_code == 200, summary.get_json()
    assert summary.get_json()["first_output_path"].endswith("bird1.jpg")
    assert client.post("/api/jobs/export", json=live).status_code == 409
    assert client.post("/api/jobs/export", json=body).status_code == 409
    response = client.post("/api/jobs/export/preflight", json=body)
    assert response.status_code == 200, response.get_json()
    # An older preview can finish on the server after the user has reviewed the final plan.
    late = client.post("/api/jobs/export/preflight", json={**live, "naming_template": "old_{original}"})
    assert late.status_code == 200 and late.get_json()["first_output_path"].endswith("old_bird1.jpg")
    assert client.post("/api/jobs/export", json={**body, "quality": 42}).status_code == 409
    job = client.post("/api/jobs/export", json=body)
    assert job.status_code == 200, job.get_json()
    result = wait_for_job_via_client(client, job.get_json()["job_id"])
    assert (tmp_path / "out" / "bird1.jpg").exists(), result
    assert client.post("/api/jobs/export", json=body).status_code == 409


def test_process_manifest_through_queue(app_and_db, monkeypatch):
    import pipeline_job
    from wait import wait_for_job_via_client

    app, db = app_and_db
    client = app.test_client()
    started = []

    def fake(job, runner, path, owner, params, **kwargs):
        from db import Database

        with Database(path) as worker:
            worker.verify_catalog_key(owner)
            started.append((owner, sorted(worker.collections.get_photo_ids(params.collection_id))))
        return {"ok": True}

    monkeypatch.setattr(pipeline_job, "run_pipeline_job", fake)
    data = client.post("/api/library/preview", json=dict(view=view(), action="process")).get_json()
    body = {"library_manifest": data["token"]}
    processes = client.get("/api/processes").get_json()
    if processes:
        body["process_id"] = processes[0]["id"]
    result = client.post("/api/pipeline/plan", json={**body, "describe_run": True})
    assert result.status_code == 200, result.get_json()
    photo_ingest.add_photo(db, folder_id=1, filename="new.jpg", extension=".jpg", file_size=10, file_mtime=2)
    db.commit()
    job = client.post("/api/jobs/pipeline", json={**body, "expected_run": result.get_json()["run"]})
    assert job.status_code == 200, job.get_json()
    finished = wait_for_job_via_client(client, job.get_json()["job_id"])
    assert finished["status"] == "completed", finished["errors"]
    assert started == [(db.catalog_key, [1, 2, 3])], finished


@pytest.mark.parametrize("action,value", [("rating", 1), ("flag", "rejected")])
def test_exact_batch_change_with_undo_and_stale_rejection(shared, action, value):
    client, db, _, _, _ = shared
    path = f"/api/batch/{action}"
    body = dict(view=view(), selection=[1, 1, 2], action=action)
    before = [r[action] for r in post(client, view=view())["photos"]]
    first, second = [client.post("/api/library/preview", json=body).get_json()["token"] for _ in range(2)]
    result = client.post(path, json={action: value, "library_manifest": first})
    assert result.get_json()["updated"] == 2
    assert client.post(path, json={action: value, "library_manifest": second}).status_code == 409
    assert client.post(path, json={action: value, "library_manifest": first}).status_code == 409
    assert client.post("/api/undo").status_code == 200
    assert [r[action] for r in post(client, view=view())["photos"]] == before


def test_overlapping_saved_views_share_edits_and_undo_but_limit_selection(shared):
    client, db, _, _, _ = shared

    def save(name, ids):
        definition = view(rules=[{"field": "photo_ids", "value": ids}])
        result = client.post("/api/library/views", json={
            "action": "create", "catalog": db.library.catalog(), "name": name, "view": definition,
        })
        return result.get_json()["id"]

    def ratings(saved_id):
        return {p["id"]: p["rating"] for p in post(client, saved_id=saved_id)["photos"]}

    first = save("First outing", [1, 2])
    second = save("Favorites", [2, 3])
    before = ratings(second)
    assert set(before) == {2, 3}
    scope = {"saved_id": first, "revision": 1, "action": "rating"}
    assert client.post("/api/library/preview", json=dict(scope, selection=[2, 3])).status_code == 400
    preview = client.post("/api/library/preview", json=dict(scope, selection=[2])).get_json()
    rating = 5 if before[2] != 5 else 1
    result = client.post("/api/batch/rating", json={"library_manifest": preview["token"], "rating": rating})
    assert result.get_json()["updated"] == 1
    assert ratings(first)[2] == rating
    assert ratings(second) == {2: rating, 3: before[3]}
    assert client.post("/api/undo").status_code == 200
    assert ratings(second) == before
    assert ratings(first)[2] == before[2]


def test_equipment_import_and_trip_rows_are_reusable_predicates(shared):
    client, db, _, _, _ = shared
    db.conn.execute("UPDATE photos SET camera_make='Example',camera_model='A',lens='Prime' WHERE id IN (1,2)")
    db.conn.execute("UPDATE photos SET timestamp='2024-01-16T11:00:00' WHERE id=2")
    db.collections.add_import("January", [1, 2])
    db.commit()
    for section in ("cameras", "lenses", "imports", "trips"):
        request = dict(view=view(), section=section)
        rows = client.post("/api/library/navigation", json=request).get_json()["nodes"]
        assert rows, section
        for row in rows:
            assert row["count"] == 2
            chosen = view(choices={section: {"id": row["id"], "op": row["op"]}})
            data = post(client, view=chosen)
            assert {r["id"] for r in data["photos"]} == {1, 2}


@pytest.mark.parametrize("sort", ["date", "date_desc"])
def test_whole_library_matches_filtered_query_with_ties_and_overlapping_grants(shared, sort):
    client, db, _, photo, sibling = shared
    with db.transaction():
        db.photo_visibility.grant(db.catalog_key, [1])
        db.conn.execute("UPDATE photos SET timestamp=CASE WHEN id=2 THEN NULL ELSE '2026-02-04T01:00:00' END")
        db.conn.executemany(
            "INSERT INTO photo_embeddings(photo_id,model,variant,embedding) VALUES (?,'sample',?,X'00')",
            [(1, ""), (1, "visual"), (2, "crop"), (photo, "visual"), (sibling, "")],
        )
    all_photos = db.library.relation([])
    rules = [{"field": "photo_ids", "value": [1, 2, 3, photo, sibling]}]
    reference = db.library.relation(rules)
    counts = db.library.totals(all_photos, "sample")
    assert counts == db.library.totals(reference, "sample") == {"total": 4, "available": 3, "indexed": 2}
    pages = [post(client, view=view(), sort=sort, page=i, size=2)["photos"] for i in (1, 2, 3)]
    expected = post(client, view=view(rules=rules), sort=sort)["photos"]
    assert pages[0] + pages[1] == expected
    assert expected[-1]["id"] == 2
    assert pages[2] == []


def test_cull_coverage_counts_each_visible_photo_once_and_tracks_changes(shared):
    client, db, _, remote, hidden = shared

    def counts(**filters):
        return post(client, view=view(**filters), tool="review", review_tool="cull")["cull"]

    with db.transaction():
        db.conn.execute("UPDATE photos SET mask_path=NULL, quality_score=NULL")
    assert counts() == {"masks": 0, "scored": 0}
    with db.transaction():
        db.conn.execute("UPDATE photos SET mask_path='mask' WHERE id IN (1, ?, ?)", (remote, hidden))
        db.conn.execute("UPDATE photos SET quality_score=0 WHERE id IN (2, ?, ?)", (remote, hidden))
    # An offline individual grant counts. Its hidden sibling does not.
    assert counts() == {"masks": 2, "scored": 2}
    assert counts(rules=[{"field": "photo_ids", "value": [1, remote, hidden]}]) == {"masks": 2, "scored": 1}
    with db.transaction():
        db.conn.execute("UPDATE photos SET mask_path=NULL WHERE id=1")
    assert counts() == {"masks": 1, "scored": 2}


@pytest.mark.parametrize("sort", ["date", "date_desc"])
def test_switching_tools_reuses_date_page_when_anchor_is_visible(shared, sort):
    _, db, _, _, hidden = shared
    first = db.library.page([], None, sort, 1, 2, False)
    anchor = first["photos"][1]["id"]
    statements = []
    db.conn.set_trace_callback(statements.append)
    try:
        assert db.library.page([], None, sort, 1, 2, False, anchor=anchor) == first
    finally:
        db.conn.set_trace_callback(None)
    assert len(statements) == 1
    assert "idx_photos_timestamp" in statements[0]
    # A different page still follows a visible anchor. A hidden one cannot move it.
    assert db.library.page([], None, sort, 2, 2, False, anchor=anchor) == first
    assert db.library.page([], None, sort, 1, 2, False, anchor=hidden) == first


DAY = {"field": "capture_period", "op": "under", "value": "2026-02-04", "workspace_id": None}
RATED = {"field": "rating", "op": ">=", "value": 4}


@pytest.mark.parametrize("definition, sort", [
    ({}, "date_desc"),
    ({"rules": [RATED]}, "date_desc"),
    ({"choices": {"species": {"id": "taxon:1", "op": "under"}}}, "date_desc"),
    ({"choices": {"dates": {"id": "none", "op": "unassigned"}}}, "date_desc"),
    ({"rules": [{"field": "timestamp", "op": "recent_days", "value": 30}]}, "date_desc"),
    ({"rules": {"mode": "none", "rules": [DAY]}}, "date_desc"),
    ({"rules": {"mode": "any", "rules": [DAY, RATED]}}, "date_desc"),
    ({"choices": {"dates": {"id": "2026-02", "op": "under"}}}, "date"),
    ({"choices": {"folders": {"id": 1, "op": "exact"}}}, "date"),
    ({"choices": {"trips": {"id": "2026-02-04:2026-02-05", "op": "under"}}}, "date"),
    ({"rules": [RATED, {"mode": "all", "rules": [DAY]}]}, "date"),
    ({"rules": {"mode": "any", "rules": [DAY, {"field": "folder", "op": "under", "value": "/extras"}]}}, "date"),
    ({"rules": [{"field": "timestamp", "op": "between", "value": ["2026-02-01", "2026-02-05"]}]}, "date"),
])
def test_dates_and_folders_default_to_oldest_first(definition, sort):
    from library_view import LibraryView

    assert LibraryView.parse(view(**definition)).default_sort() == sort


def test_automatic_order_follows_each_view(shared):
    client, db, _, _, _ = shared
    with db.transaction():
        db.conn.execute("UPDATE photos SET timestamp='2026-02-04T0' || (4 - id) || ':00:00' WHERE id IN (1, 2)")
        db.conn.execute("UPDATE photos SET timestamp=NULL WHERE id=3")
    everything = post(client, view=view(), sort="auto")
    assert everything["default_sort"] == "date_desc"
    assert everything["photos"] == post(client, view=view(), sort="date_desc")["photos"]

    day = view(choices={"dates": {"id": "2026-02-04", "op": "under"}})
    pages = [post(client, view=day, sort="auto", page=i, size=1) for i in (1, 2, 3)]
    ids = [row["id"] for data in pages for row in data["photos"]]
    assert pages[0]["default_sort"] == "date"
    assert [pid for pid in ids if pid in (1, 2)] == [2, 1]
    # A second rule takes the general query; both must agree on ties.
    general = view(**{k: v for k, v in day.items() if k == "choices"},
                   rules=[{"field": "photo_ids", "value": ids}])
    assert ids == [row["id"] for row in post(client, view=general, sort="date")["photos"]]
    assert ids == post(client, view=day, ids_only=True, sort="auto")["ids"]

    saved = client.post("/api/library/views", json={
        "action": "create", "catalog": db.library.catalog(), "name": "One day", "view": day,
    }).get_json()
    data = post(client, saved_id=saved["id"], sort="auto", size=1)
    assert (data["default_sort"], data["photos"]) == ("date", pages[0]["photos"])


@pytest.mark.parametrize("section", ["folders", "dates"])
def test_whole_library_sidebar_matches_explicit_photo_selection(shared, section):
    client, _, _, remote, hidden = shared

    def navigate(source):
        response = client.post("/api/library/navigation", json={"view": source, "section": section})
        assert response.status_code == 200
        return response.get_json()

    explicit = view(rules=[{"field": "photo_ids", "value": [1, 2, 3, remote, hidden]}])
    assert navigate(view()) == navigate(explicit)


def test_library_query_uses_membership_indexes(shared):
    _, db, _, _, _ = shared
    rel = db.library.relation([])
    details = [r["detail"] for r in db.conn.execute("EXPLAIN QUERY PLAN " + rel.sql, rel.params)]
    assert not any("photo_workspace_visibility" in text for text in details)
    assert any("library_photos" in text for text in details)
    assert any("library_folders" in text for text in details)


def test_upgrade_and_reopen_keeps_catalog_identity(tmp_path):
    import sqlite3

    import schema
    from db import Database

    path = str(tmp_path / "upgrade.db")
    with Database(path) as db:
        owner = db.catalog_key
        db.commit()
    with sqlite3.connect(path) as conn:
        for trigger in ("invalidate_library_folder", "invalidate_library_target"):
            conn.execute(f"DROP TRIGGER {trigger}")
        for table in ("library_targets", "library_manifests", "library_snapshot_members", "library_views"):
            conn.execute(f"DROP TABLE {table}")
        conn.execute("DELETE FROM db_meta WHERE key='library_id'")
        conn.execute("PRAGMA user_version=72")
    schema.ensure_schema(path)
    with Database(path, initialize_schema=False) as upgraded:
        key = upgraded.library.catalog()
        assert len(key) == 32
        assert upgraded.catalog_settings.get(owner)
        assert upgraded.library.list_saved() == []
    schema.ensure_schema(path)
    with Database(path, initialize_schema=False) as reopened:
        assert reopened.library.catalog() == key


def test_saved_manual_ids_and_snapshots_follow_photo_merges(app_and_db):
    from repositories.photo_row_deletion import photo_row_deletion

    app, db = app_and_db
    client = app.test_client()
    duplicate = photo_ingest.add_photo(
        db, folder_id=1, filename="duplicate.jpg", extension=".jpg", file_size=10, file_mtime=2
    )
    db.commit()
    body = dict(
        view=view(rules=[{"field": "photo_ids", "value": [duplicate]}]), name="Keep", catalog=db.library.catalog()
    )
    ids = [
        client.post("/api/library/views", json=dict(body, action=action)).get_json()["id"]
        for action in ("create", "snapshot")
    ]
    with db.transaction():
        with photo_row_deletion(db.conn) as rows:
            rows.delete({duplicate: 1})
    for view_id in ids:
        assert [r["id"] for r in post(client, saved_id=view_id)["photos"]] == [1]


def test_view_comparison_includes_differences_and_group_organization(shared):
    client, db, owner, remote, _ = shared
    selection = view(rules=[{"field": "photo_ids", "value": [1, remote]}])
    catalog = db.library.catalog()
    saved = client.post(
        "/api/library/views", json=dict(action="create", catalog=catalog, view=selection, name="Shared")
    ).get_json()
    result = client.post(
        "/api/library/views",
        json=dict(action="group", catalog=catalog, name="Trips", revision=1, saved_id=saved["id"]),
    )
    assert result.status_code == 200
    assert db.library.list_saved()[0]["group_name"] == "Trips"
    assert post(client, saved_id=saved["id"])["total"] == 2


def _work_locally(db, photo_id):
    folder = dict(db.folders.get(db.photos.get(photo_id)["folder_id"]))
    db.local_folders.create_staging(folder["id"], 0)
    db.local_folders.add_mapping(folder["id"], {
        "folder_id": folder["id"], "source_path": folder["path"], "local_path": "/local",
        "status": "ok", "is_root": 1,
    })


@pytest.mark.parametrize("state", ["pending", "sending"])
def test_photos_waiting_for_the_nas_stay_editable(shared, state):
    client, db, _, _, _ = shared
    with db.transaction():
        db.pending_archives.register("move", "/safe", "/photos/2024", {})
        db.pending_archives.set_state("move", state)
    assert client.post("/api/library/inspector", json=dict(view=view(), selection=[1])).get_json()["editable"]
    for action in ("process", "export", "collection", "rating", "flag", "color_label"):
        plan = client.post("/api/library/preview", json=dict(view=view(), selection=[1], action=action)).get_json()
        assert not plan["blocked"] and plan["token"], action
    response = client.post("/api/batch/rating", json={"photo_ids": [1], "rating": 5, "require_editable": True})
    assert response.status_code == 200
    assert db.photos.get(1)["rating"] == 5
    response = client.post("/api/photos/1/flag", json={"flag": "flagged", "require_editable": True})
    assert response.status_code == 200
    assert db.photos.get(1)["flag"] == "flagged"


def test_changed_settings_block_actions(shared):
    client, db, owner, _, _ = shared
    data = dict(view=view(), selection=[1], action="rating")
    token = client.post("/api/library/preview", json=data).get_json()["token"]
    with db.transaction():
        db.conn.execute(
            "UPDATE catalog_settings SET config_overrides=? WHERE id=?", ('{"similarity_threshold":0.2}', owner)
        )
    response = client.post("/api/batch/rating", json=dict(library_manifest=token, rating=2))
    assert response.status_code == 409


@pytest.mark.parametrize("state, moving", [("staging", True), ("active", False), ("syncing", True)])
def test_work_locally_folders_take_edits_and_file_actions_wait_for_the_copy(shared, state, moving):
    client, db, _, _, _ = shared
    with db.transaction():
        _work_locally(db, 1)
        db.conn.execute("UPDATE local_folders SET state=?", (state,))
    selected = dict(view=view(), selection=[1])
    assert client.post("/api/library/inspector", json=selected).get_json()["editable"]
    assert post(client, **selected, check_edits=True) == {"editable": True, "files_moving": moving}
    for action in ("process", "export"):
        plan = client.post("/api/library/preview", json=dict(selected, action=action)).get_json()
        assert plan["blocked"] is moving
        assert ("token" in plan) is not moving
    for action, value in (("rating", 5), ("flag", "flagged"), ("color_label", "blue")):
        plan = client.post("/api/library/preview", json=dict(selected, action=action)).get_json()
        saved = client.post(f"/api/batch/{action}", json={"library_manifest": plan["token"], action: value})
        assert saved.status_code == 200, saved.get_json()
    assert client.post("/api/photos/edit-recipe/apply", json={
        "require_editable": True, "photo_ids": [1], "recipe": {"rotation": 90},
    }).get_json()["applied"] == [1]
    photo = db.photos.get(1)
    assert (photo["rating"], photo["flag"], db.photo_labels.get(1)) == (5, "flagged", "blue")


def test_a_copy_that_starts_after_the_preview_stops_the_job(shared):
    from services import library_actions

    client, db, _, _, _ = shared
    data = dict(view=view(), selection=[1], action="process")
    token = client.post("/api/library/preview", json=data).get_json()["token"]
    with db.transaction():
        _work_locally(db, 1)
    with pytest.raises(ValueError, match="storage changed"):
        library_actions.verify(db, token, "process")


def _stat_hook(monkeypatch, hook):
    """Run ``hook`` each time a batch action checks an original."""
    from services import library_actions

    real = library_actions.os.stat

    def stat(path, *args, **kwargs):
        if str(path).startswith("/photos/"):
            hook()
        return real(path, *args, **kwargs)

    monkeypatch.setattr(library_actions.os, "stat", stat)


@pytest.mark.parametrize("action, value", [("rating", 4), ("flag", "flagged"), ("color_label", "blue")])
def test_batch_checks_originals_without_blocking_other_writers(shared, monkeypatch, action, value):
    client, db, _, _, _ = shared
    preview = client.post("/api/library/preview", json=dict(view=view(), selection=[1, 2, 3], action=action)).json
    checks = []

    def other_writer():
        with contextlib.closing(sqlite3.connect(db._db_path, timeout=0)) as other:
            other.execute("BEGIN IMMEDIATE")
            other.rollback()
        checks.append(True)

    _stat_hook(monkeypatch, other_writer)
    result = client.post(f"/api/batch/{action}", json={"library_manifest": preview["token"], action: value})
    assert result.status_code == 200, result.json
    assert result.json["updated"] == 3
    assert len(checks) == 3


def test_batch_refuses_a_photo_changed_during_the_file_check(shared, monkeypatch):
    client, db, _, _, _ = shared
    preview = client.post("/api/library/preview", json=dict(view=view(), selection=[1, 2], action="rating")).json
    before = db.photos.get(1)["rating"]

    def edit():
        with contextlib.closing(sqlite3.connect(db._db_path)) as other, other:
            other.execute("UPDATE photos SET file_size = 678 WHERE id = 2")

    _stat_hook(monkeypatch, edit)
    result = client.post("/api/batch/rating", json={"library_manifest": preview["token"], "rating": before + 1})
    assert result.status_code == 409
    assert "changed" in result.json["error"]
    assert db.photos.get(1)["rating"] == before


def test_queued_cancel_releases_manifest_without_running(app_and_db, monkeypatch):
    app, db = app_and_db
    client = app.test_client()
    from jobs import JobRunner

    pending = {}

    def enqueue(self, work, **kwargs):
        pending.update(kwargs)
        return "pending"

    monkeypatch.setattr(JobRunner, "enqueue_pipeline", enqueue)
    token = client.post("/api/library/preview", json=dict(view=view(), action="process")).get_json()["token"]
    body = {"library_manifest": token}
    plan = client.post("/api/pipeline/plan", json={**body, "describe_run": True}).get_json()
    job = client.post("/api/jobs/pipeline", json={**body, "expected_run": plan["run"]})
    assert job.status_code == 200, job.get_json()
    assert db.library.manifest(token)[0]["consumed"]
    pending["on_never_started"]()
    with pytest.raises(ValueError, match="expired"):
        db.library.manifest(token)


@pytest.mark.parametrize("job_type", ["export", "google-photos"])
@pytest.mark.parametrize("stop", ["cancel", "shutdown"])
def test_held_export_releases_manifest_without_running(app_and_db, monkeypatch, tmp_path, job_type, stop):
    from PIL import Image

    app, db = app_and_db
    client = app.test_client()
    runner = app._job_runner
    monkeypatch.setattr(runner, "hold_requested", lambda: True)

    def unexpected_worker(job, work):
        pytest.fail(f"Held {job['type']} started a worker")

    monkeypatch.setattr(runner._workers, "start", unexpected_worker)
    originals = tmp_path / "originals"
    originals.mkdir()
    for name in ("bird1.jpg", "bird3.jpg"):
        Image.new("RGB", (128, 96), "blue").save(originals / name)
    with db.transaction():
        db.conn.execute("UPDATE folders SET path=? WHERE id=1", (str(originals),))
    preview = client.post("/api/library/preview", json=dict(view=view(), action="export", selection=[1, 3]))
    assert preview.status_code == 200, preview.json
    token = preview.json["token"]
    body = {"library_manifest": token}
    if job_type == "export":
        body["destination"] = str(tmp_path / "out")
        preflight = client.post("/api/jobs/export/preflight", json=body)
        assert preflight.status_code == 200, preflight.json
    else:
        google = app.extensions["publishing_schedule"].google
        monkeypatch.setattr(google, "read", lambda: {
            "connection": "test", "profile": "profile", "email": "owner@example.org",
        })
        body["album"] = "Birds"
        preflight = client.post("/api/google-photos/preview", json=body)
        assert preflight.status_code == 200, preflight.json
        body["revision"] = preflight.json["revision"]
    response = client.post(f"/api/jobs/{job_type}", json=body)
    assert response.status_code == 200, response.json
    job_id = response.json["job_id"]
    assert runner.get(job_id)["status"] == "queued"
    manifest, targets = db.library.manifest(token)
    assert manifest["consumed"]
    assert set(targets) == {1, 3}

    if stop == "cancel":
        assert client.post(f"/api/jobs/{job_id}/cancel").status_code == 200
    else:
        assert runner.shutdown(timeout=30)

    assert runner.get(job_id)["status"] == "cancelled"
    with pytest.raises(ValueError, match="expired"):
        db.library.manifest(token)
    assert not db.conn.execute("SELECT 1 FROM library_targets WHERE token=?", (token,)).fetchall()


def test_imported_view_highlights_use_only_scoped_contenders(shared):
    client, db, owner, _, _ = shared
    with db.transaction():
        db.conn.execute("UPDATE photos SET quality_score=0.9")
        db.conn.execute("UPDATE keywords SET type='taxonomy',is_species=1")
    data = post(
        client,
        view=view(source={"kind": "imported", "id": owner}, rules=[{"field": "photo_ids", "value": [1]}]),
        tool="highlights",
    )
    assert data["total"] == 1
    assert len(data["groups"]) == 1
    assert data["groups"][0]["id"] == 1
    assert db.catalog_key == owner


@pytest.mark.parametrize("stacked", [False, True])
def test_show_in_folder_finds_the_page_under_current_sort(shared, stacked):
    client, _, _, remote, _ = shared
    detail = post(client, view=view(), photo_id=1)
    folder = view(choices={"folders": {"id": detail["folder_id"], "op": "exact"}})
    page = post(client, view=folder, size=1, sort="name", group="folder", anchor=3, stacks=stacked)
    assert page["page"] == 2
    assert [row["id"] for row in page["photos"]] == [3]
    assert page["photos"][0]["browse_group"]
    assert post(client, view=folder, size=1, sort="name", anchor=remote)["page"] == 1


def test_folder_tree_includes_visible_empty_ancestors(shared):
    client, _, _, _, _ = shared
    filtered = view(rules=[{"field": "photo_ids", "value": [2]}])
    rows = client.post("/api/library/navigation", json=dict(view=filtered, section="folders")).get_json()["folders"]
    assert [(row["total"], row["subtree"]) for row in rows] == [(0, 1), (1, 1)]


def test_library_date_ranges_use_inclusive_camera_days_and_leave_other_dates_selectable(shared):
    client, db, _, remote, _ = shared
    with db.transaction():
        db.conn.executemany("UPDATE photos SET timestamp=? WHERE id=?", [
            ("2026-01-31T00:10:00+12:00", 1), ("2026-02-01T23:59:59.999999-08:00", 2),
            ("2026-02-30", 3), ("2026-03-01", remote),
        ])

    def dates(period):
        return view(choices={"dates": {"op": "range", "id": period}})

    window = dates("2026-01-31/2026-02-01")
    assert set(post(client, view=window, ids_only=True)["ids"]) == {1, 2}
    assert post(client, view=dates("/2026-01-31"), ids_only=True)["ids"] == [1]
    assert set(post(client, view=dates("2026-02-01/"), ids_only=True)["ids"]) == {2, remote}
    nodes = client.post("/api/library/navigation", json=dict(view=window, section="dates")).get_json()["nodes"]
    assert "2026-03-01" in {node["id"] for node in nodes}
    for invalid in ("/", "2026-02-04/2026-02-01", "2026-02-29/", "2026-01-01", "a/b"):
        assert client.post("/api/library/resolve", json=dict(view=dates(invalid))).status_code == 400


def test_library_day_sets_match_only_the_chosen_camera_days(shared):
    client, db, _, remote, _ = shared
    with db.transaction():
        db.conn.executemany("UPDATE photos SET timestamp=? WHERE id=?", [
            ("2026-12-06T00:10:00+12:00", 1), ("2026-12-07T23:59:59.999999-08:00", 2),
            ("2026-12-08T09:00:00", 3), ("2026-12-10T09:00:00", remote),
        ])

    def days(chosen):
        return view(choices={"dates": {"op": "days", "id": chosen}})

    # Consecutive days join one span; the gap at Dec 9 keeps Dec 10 separate.
    chosen = days("2026-12-06,2026-12-07,2026-12-10")
    assert set(post(client, view=chosen, ids_only=True)["ids"]) == {1, 2, remote}
    assert post(client, view=days("2026-12-08"), ids_only=True)["ids"] == [3]
    assert set(post(client, view=days("2026-12-10,2026-12-06"), ids_only=True)["ids"]) == {1, remote}
    nodes = client.post("/api/library/navigation", json=dict(view=chosen, section="dates")).get_json()["nodes"]
    assert "2026-12-08" in {node["id"] for node in nodes}
    for invalid in ("", "2026-12-06,", "2026-02-30", "20261206", "2026-12"):
        assert client.post("/api/library/resolve", json=dict(view=days(invalid))).status_code == 400


def test_library_day_sets_refuse_too_many_separate_runs(shared):
    client, _, _, _, _ = shared

    def status(years):
        chosen = ",".join(f"{2000 + year}-01-01" for year in range(years))
        return client.post("/api/library/resolve", json=dict(view=view(
            choices={"dates": {"op": "days", "id": chosen}}))).status_code

    assert (status(1000), status(1001)) == (200, 400)


def test_library_day_sets_stay_within_sqlite_expression_depth():
    import sqlite3

    from repositories.navigation import _MAX_DAY_RUNS, date_condition

    conn = sqlite3.connect(":memory:")
    conn.setlimit(sqlite3.SQLITE_LIMIT_EXPR_DEPTH, 1000)
    conn.execute("CREATE TABLE photos (id INTEGER PRIMARY KEY, timestamp TEXT)")
    conn.executemany("INSERT INTO photos (timestamp) VALUES (?)",
                     [("2000-01-01T09:00:00",), ("2000-01-02T09:00:00",),
                      (f"{1999 + _MAX_DAY_RUNS}-01-01T09:00:00",)])
    chosen = ",".join(f"{2000 + year}-01-01" for year in range(_MAX_DAY_RUNS))
    sql, params = date_condition("days", chosen)
    rows = conn.execute(f"SELECT id FROM photos p WHERE {sql} ORDER BY id", params).fetchall()
    assert rows == [(1,), (3,)]


def test_library_day_sets_read_in_shooting_order():
    from library_view import LibraryView

    chosen = view(choices={"dates": {"op": "days", "id": "2026-12-06,2026-12-08"}})
    assert LibraryView.parse(chosen).default_sort() == "date"


def test_library_year_follows_camera_dates_and_preserves_page_ties(shared):
    client, db, _, remote, sibling = shared
    stamp = "2026-01-01T00:10:00+12:00"
    with db.transaction():
        db.conn.execute("UPDATE photos SET timestamp=?", (stamp,))
        db.conn.execute("UPDATE photos SET timestamp='2026-02-29' WHERE id=3")
    # The local New Year frames share a timestamp (one burst on two drives).
    # The invalid day and the ungranted sibling must not reach any page.
    for period in ("2026", "2026-01", "2026-01-01"):
        dated = view(choices={"dates": {"id": period, "op": "under"}})
        pages = [post(client, view=dated, size=2, page=i) for i in (1, 2)]
        assert [(r["total"], r["offline"]) for r in pages] == [(3, 1), (3, 1)]
        frames = pages[0]["photos"] + pages[1]["photos"]
        assert [p["id"] for p in frames] == [1, 2, remote]
        assert sibling not in {p["id"] for p in frames}
    extra = view(choices=dated["choices"], rules=[{"field": "photo_ids", "value": [remote]}])
    assert [p["id"] for p in post(client, view=extra)["photos"]] == [remote]


@pytest.mark.parametrize("tool", ["highlights", "life-list", "keywords"])
def test_library_group_pages_match_filtered_results_for_aliases_and_hidden_photos(shared, tool):
    client, db, _, remote, sibling = shared
    with db.transaction():
        db.conn.execute("DELETE FROM photo_keywords")
        db.conn.executemany(
            "INSERT INTO taxa(id,inat_id,name,rank) VALUES (?,?,?,'species')",
            [(901, 801, "Red Finch"), (902, 802, "Gold Finch"), (903, 803, "Hidden")],
        )
        db.conn.executemany(
            "INSERT INTO keywords(id,name,type,taxon_id,source_taxon_id) VALUES (?,?,'taxonomy',?,?)",
            [(701, "Red", 901, None), (702, "Alias", None, 801), (703, "Gold", 902, None), (704, "Hidden", 903, None)],
        )
        db.conn.executemany(
            "INSERT INTO photo_keywords(photo_id,keyword_id) VALUES (?,?)",
            [(1, 701), (1, 702), (remote, 702), (2, 703), (sibling, 704), (sibling, 701)],
        )
        db.conn.execute("UPDATE photos SET rating=CASE WHEN id=? THEN 5 WHEN id=? THEN 4 ELSE 1 END", (sibling, remote))

    # Matching every ID goes through the general, filtered query.
    manual = view(rules=[{"field": "photo_ids", "value": [1, 2, 3, remote, sibling]}])
    expected = post(client, tool=tool, view=manual)["groups"]
    # Both sightings count. Species covers prefer an available photo over an offline file.
    winner = remote if tool == "keywords" else 1
    assert [(g["label"], g["total"], g["id"]) for g in expected] == [("Gold Finch", 1, 2), ("Red Finch", 2, winner)]
    for page in (1, 2):
        actual = post(client, tool=tool, view=view(), size=1, page=page)
        assert actual["card_total"] == 2
        assert actual["groups"] == [expected[page - 1]]
    match = post(client, tool=tool, view=view(), term="ReD")
    assert match["card_total"] == 1
    assert match["groups"][0]["folder_status"] == ("missing" if tool == "keywords" else "ok")
    assert post(client, tool=tool, view=view(), term="hidden")["groups"] == []


def test_visual_ranking_streams_vectors_and_keeps_one_global_order(monkeypatch):
    import numpy as np
    from services.visual_scope import VisualScope

    scorer = VisualScope()
    scorer._text_query_cache[("model", "bird")] = np.array([1.0, 0.0], dtype=np.float32)
    stack = np.stack
    batches = []

    def record_batch(rows):
        batches.append(len(rows))
        return stack(rows)

    monkeypatch.setattr(np, "stack", record_batch)

    def pairs():
        for pid in range(3001):
            if pid == 3000:
                assert batches, "The scorer read every vector before starting"
            score = {0: 0.3, 1287: 0.95, 3000: 0.7}.get(pid, 0.05)
            yield pid, np.array([score, 0.0], dtype=np.float32).tobytes()

    info, ids, scores = scorer.score({"prompt": "bird", "strength": "balanced"}, {"name": "model"}, pairs(), 4000)
    assert ids == [1287, 3000, 0]
    assert scores == {0: 0.3, 1287: 0.95, 3000: 0.7}
    assert (info["candidates"], info["indexed"], info["matched"]) == (4000, 3001, 3)
    assert len(batches) > 1


def test_visual_search_uses_an_installed_index_without_switching_classifiers(shared, monkeypatch):
    import models
    import numpy as np
    import text_encoder

    client, db, _, _, hidden = shared
    classifier = {"name": "iNat21", "model_type": "timm", "downloaded": True, "id": models.DEFAULT_MODEL_ID}
    clip = {"name": "BioCLIP", "model_str": "clip", "weights_path": "/clip", "downloaded": True, "id": "clip"}
    newer = {**clip, "name": "BioCLIP-2.5", "id": "bioclip-2.5-vith14"}
    missing = {**clip, "name": "Removed", "id": "removed", "downloaded": False}
    monkeypatch.setattr(models, "get_models", lambda: [missing, newer, classifier, clip])
    vector = np.array([1.0, 0.0], dtype=np.float32)

    def encode(query, model_str, pretrained_str):
        assert (query, model_str, pretrained_str) == ("bird", "clip", "/clip")
        return vector

    monkeypatch.setattr(text_encoder, "encode_text", encode)
    with db.transaction():
        for pid, model, variant in [
            (1, "BioCLIP", ""), (2, "BioCLIP", "crop"), (2, "Removed", ""),
            (3, "BioCLIP-2.5", "crop"), (hidden, "BioCLIP-2.5", ""),
        ]:
            db.masks_features.upsert_embedding(pid, model, vector.tobytes(), variant)

    summary = post(client, view=view())
    assert summary["visual_search"] and summary["model"] == "BioCLIP"
    assert (summary["indexed"], summary["total"]) == (1, 4)
    rules = [{"field": "has_visual_index", "op": "is", "value": 1}]
    assert post(client, view=view(rules=rules), ids_only=True)["ids"] == [1]
    query = {"prompt": "bird"}
    data = post(client, view=view(visual=query))
    assert data["coverage"]["model"] == "BioCLIP"
    assert [row["id"] for row in data["photos"]] == [1]
    filtered = client.post("/api/photos/query", json={"visual": query, "rules": rules}).json
    assert filtered["visual"]["model"] == "BioCLIP"
    assert [row["id"] for row in filtered["photos"]] == [1]
    direct = client.get("/api/photos/search?q=bird&ids_only=1").json
    assert direct["model_used"] == "BioCLIP" and direct["photo_ids"] == [1]
    assert models.get_active_model() == classifier

    models.set_active_model(newer["id"])
    summary = post(client, view=view())
    assert summary["model"] == newer["name"] and summary["indexed"] == 0
    empty = client.post("/api/library/resolve", json={"view": view(visual=query)})
    assert empty.status_code == 400
    assert empty.json["code"] == "visual_setup_required"


def test_streamed_visual_scope_obeys_individual_grants_and_model_coverage(shared, monkeypatch):
    import sys
    from types import SimpleNamespace

    import models
    import numpy as np

    client, db, owner, remote, sibling = shared
    vector = np.array([1.0, 0.0], dtype=np.float32)
    monkeypatch.setattr(models, "get_active_model", lambda: {"name": "demo", "model_str": "demo"})
    monkeypatch.setitem(sys.modules, "text_encoder", SimpleNamespace(encode_text=lambda *a, **kw: vector))
    with db.transaction():
        db.conn.executemany(
            "INSERT INTO photo_embeddings(photo_id,model,variant,embedding) VALUES (?,?,?,?)",
            [
                (pid, model, variant, vector.tobytes())
                for pid, model, variant in (
                    (1, "demo", ""),
                    (2, "demo", "crop"),
                    (3, "other", ""),
                    (remote, "demo", ""),
                    (sibling, "demo", ""),
                )
            ],
        )
    query = view(visual={"prompt": "bird", "strength": "balanced"})
    data = post(client, view=query)
    assert {row["id"] for row in data["photos"]} == {1, remote}
    assert all(row["similarity"] == 1.0 for row in data["photos"])
    assert data["coverage"]["indexed"] == 2
    assert data["coverage"]["candidates"] == 4
    assert post(client, view=query, ids_only=True)["coverage"] == data["coverage"]
    assert data["visual_search"] is True

    # The older photo scores higher. A date sort would put it last.
    with db.transaction():
        db.conn.execute("UPDATE photo_embeddings SET embedding=? WHERE photo_id=?",
                        (np.array([0.5, 0.0], dtype=np.float32).tobytes(), remote))
    for stacks in (False, True):
        opts = dict(view=query, sort="date_desc", stacks=stacks)
        assert post(client, **opts, size=1)["photos"][0]["id"] == 1
        second = post(client, **opts, size=1, anchor=remote)
        assert second["page"] == 2 and second["photos"][0]["id"] == remote
        assert post(client, **opts, ids_only=True)["ids"] == [1, remote]

    ids = [1, remote, sibling]
    assert [pid for pid, _ in db.masks_features.iter_embeddings("demo", photo_ids=ids)] == [1]
    with db.transaction():
        db.photo_visibility.grant(owner, [remote])
    rows = db.masks_features.iter_embeddings("demo", photo_ids=ids, include_offline_folders=True)
    assert {pid for pid, _ in rows} == {1, remote}


def test_catalog_batch_combines_linked_and_individually_granted_photos(shared):
    client, db, owner, remote, sibling = shared
    ids = [2, remote]
    data = client.post("/api/library/preview", json=dict(action="rating", view=view(), selection=ids)).json
    assert "owners" not in data
    result = client.post("/api/batch/rating", json={"rating": 4, "library_manifest": data["token"]})
    assert result.status_code == 200, result.json
    assert db.photo_visibility.visible_photo_ids([remote, sibling]) == [remote]
    assert [db.photos.get(i)["rating"] for i in ids] == [4, 4]
    assert client.post("/api/undo").status_code == 200
    assert [db.photos.get(i)["rating"] for i in ids] == [0, 0]
    assert db.catalog_key == owner


def test_multiple_folder_branches_are_live_and_respect_exclusions(shared):
    client, db, owner, photo, sibling = shared
    extra = post(client, view=view(), photo_id=photo)["folder_id"]
    choice = {"id": [1, extra], "op": "under"}
    single = view(choices={"folders": choice})
    assert post(client, view=single)["total"] == 4
    choice["exclude"] = [extra]
    assert {row["id"] for row in post(client, view=single)["photos"]} == {1, 2, 3}
    choice["id"] = []
    assert client.post("/api/library/resolve", json=dict(view=single)).status_code == 400


def test_fixed_review_is_scoped_to_one_window(shared):
    client, db, owner, remote, sibling = shared
    preview = client.post("/api/library/preview", json=dict(action="collection", view=view(), selection=[2, remote]))
    result = client.post("/api/library/collections", json=dict(
        token=preview.json["token"], name="Review", action="collection"))
    assert result.status_code == 200, result.json
    headers = {"X-Vireo-Review": result.json["review"]}
    for photo_id in [2, remote]:
        assert client.get(f"/api/photos/{photo_id}", headers=headers).status_code == 200
    for photo_id in [1, sibling]:
        assert client.get(f"/api/photos/{photo_id}", headers=headers).status_code == 404
    assert client.get(f"/api/photos/{remote}").status_code == 200
    assert client.get("/api/photos/1", headers={"X-Vireo-Review": "missing"}).status_code == 409
    assert db.catalog_key == owner


def test_mixed_export_and_process_use_private_connections(shared, tmp_path, monkeypatch):
    import pipeline_job
    from PIL import Image
    from wait import wait_for_job_via_client

    client, db, owner, remote, sibling = shared
    extra = tmp_path / "other"
    extra.mkdir()
    for path in (tmp_path / "bird1.jpg", extra / "remote.jpg", extra / "hidden.jpg"):
        Image.new("RGB", (128, 96), "blue").save(path)
    with db.transaction():
        db.conn.execute("UPDATE folders SET path=? WHERE id=1", (str(tmp_path),))
        db.conn.execute("UPDATE folders SET status='ok',path=? WHERE id=(SELECT folder_id FROM photos WHERE id=?)",
                        (str(extra), remote))
    selection = [1, 2, remote]
    started = []

    def fake(job, runner, path, owner, params, **kwargs):
        with pipeline_job._pipeline_database_factory(owner, params)(path) as worker:
            started.append(sorted(worker.collections.get_photo_ids(params.collection_id)))
        return {"ok": True}

    monkeypatch.setattr(pipeline_job, "run_pipeline_job", fake)
    preview = client.post("/api/library/preview", json=dict(action="process", view=view(), selection=selection))
    body = dict(library_manifest=preview.json["token"])
    processes = client.get("/api/processes").json
    if processes:
        body["process_id"] = processes[0]["id"]
    plan = client.post("/api/pipeline/plan", json={**body, "describe_run": True})
    assert plan.status_code == 200, plan.json
    job = client.post("/api/jobs/pipeline", json={**body, "expected_run": plan.json["run"]})
    assert job.status_code == 200, job.json
    finished = wait_for_job_via_client(client, job.json["job_id"])
    assert finished["status"] == "completed", finished["errors"]
    assert started == [selection]
    preview = client.post("/api/library/preview", json=dict(action="export", view=view(), selection=[1, remote]))
    body = dict(library_manifest=preview.json["token"], destination=str(tmp_path / "out"))
    check = client.post("/api/jobs/export/preflight", json=body)
    assert check.status_code == 200, check.json
    job = client.post("/api/jobs/export", json=body)
    assert job.status_code == 200, job.json
    finished = wait_for_job_via_client(client, job.json["job_id"])
    assert finished["status"] == "completed", finished["errors"]
    assert {p.name for p in (tmp_path / "out").glob("*.jpg")} == {"bird1.jpg", "remote.jpg"}
    assert db.photo_visibility.visible_photo_ids([remote, sibling]) == [remote]


def test_review_export_projects_targets_into_worker(shared, tmp_path):
    from PIL import Image
    from wait import wait_for_job_via_client

    client, db, owner, remote, sibling = shared
    extra = tmp_path / "other"
    extra.mkdir()
    for path in (tmp_path / "bird1.jpg", extra / "remote.jpg"):
        Image.new("RGB", (128, 96), "blue").save(path)
    with db.transaction():
        db.conn.execute("UPDATE folders SET path=? WHERE id=1", (str(tmp_path),))
        db.conn.execute("UPDATE folders SET status='ok',path=? WHERE id=(SELECT folder_id FROM photos WHERE id=?)",
                        (str(extra), remote))
    preview = client.post("/api/library/preview", json=dict(action="collection", view=view(), selection=[1, remote]))
    result = client.post("/api/library/collections", json=dict(
        token=preview.json["token"], name="Review", action="collection"))
    assert result.status_code == 200, result.json
    headers = {"X-Vireo-Review": result.json["review"]}
    body = dict(photo_ids=[1, remote], destination=str(tmp_path / "out"))
    job = client.post("/api/jobs/export", json=body, headers=headers)
    assert job.status_code == 200, job.json
    finished = wait_for_job_via_client(client, job.json["job_id"])
    assert finished["status"] == "completed", finished["errors"]
    assert not finished["errors"]
    assert {p.name for p in (tmp_path / "out").glob("*.jpg")} == {"bird1.jpg", "remote.jpg"}
    assert db.photo_visibility.visible_photo_ids([remote]) == [remote]


def _outside_photo_set(db, photo):
    """Keep ``photo`` in the library without a grant, as an upgraded earlier import can."""
    with db.transaction():
        db.conn.execute("UPDATE library_photos SET independent=1 WHERE photo_id=?", (photo,))
        db.conn.execute("DELETE FROM workspace_photos WHERE photo_id=?", (photo,))
    assert db.library.contains(photo)
    assert db.photo_visibility.visible_photo_ids([photo]) == []


def _fixed(client, ids):
    preview = client.post("/api/library/preview", json=dict(action="collection", view=view(), selection=ids))
    assert preview.status_code == 200, preview.json
    created = client.post(
        "/api/library/collections", json=dict(action="collection", token=preview.json["token"], name="Review these")
    )
    assert created.status_code == 200, created.json
    return created.json["collection"], {"X-Vireo-Review": created.json["review"]}


def test_fixed_id_conflicts_link_requires_the_matching_review(shared):
    client, _, _, remote, _ = shared
    cid, headers = _fixed(client, [2, remote])
    token = headers["X-Vireo-Review"]
    path = "/id-conflicts/review"
    params = dict(collection_id=cid, library_review=token)
    assert client.get(path, query_string=params).status_code == 200
    for invalid in ({}, {"collection_id": cid}, {"library_review": token},
                    dict(params, collection_id=cid + 1), dict(params, library_review="missing")):
        assert client.get(path, query_string=invalid).status_code == 409
    assert client.get("/id-conflicts").status_code == 200


def test_mixed_collection_reopens_with_its_original_review_scope(shared):
    client, db, _, remote, sibling = shared
    _outside_photo_set(db, remote)
    with db.transaction():
        db.conn.execute("UPDATE folders SET status='ok'")
    cid, headers = _fixed(client, [2, remote])
    params = dict(collection_id=cid)
    scope = dict(view=view(), ids_only=True, collection_id=cid)
    assert client.post("/api/library/resolve", json={**scope, "review_token": "wrong"}).status_code == 400
    assert set(post(client, **scope, review_token=headers["X-Vireo-Review"])["ids"]) == {2, remote}
    first = client.get("/api/photos", query_string=params, headers=headers)
    assert {p["id"] for p in first.json["photos"]} == {2, remote}
    assert client.get(f"/api/photos/{sibling}", headers=headers).status_code == 404
    assert client.get(f"/api/photos/{remote}").status_code == 404
    options = client.get("/api/dashboard/options").json["collections"]
    offered = [row for row in options if row["id"] == cid and not row["degraded"]]
    reopened = client.get("/api/photos", query_string=params)
    assert not offered
    assert reopened.status_code == 409
    assert db.collections.get_photo_ids(cid) == []
    reviews = client.get("/api/library/views?reviews=1").json["reviews"]
    review, = [r for r in reviews if r["collection"] == cid]
    resumed = client.get("/api/photos", query_string=params, headers={"X-Vireo-Review": review["review"]})
    assert {p["id"] for p in resumed.json["photos"]} == {2, remote}
    assert client.get(f"/api/photos/{remote}").status_code == 404


def test_review_counts_are_isolated_from_the_workspace_cache(shared):
    client, db, _, remote, _ = shared
    _outside_photo_set(db, remote)
    _, headers = _fixed(client, [2])

    def nav(h, section):
        return client.post("/api/browse/navigation/" + section, headers=h, json={}).json["total"]

    def summary(h):
        return client.get("/api/browse/summary", headers=h).json["filtered_total"]

    # Two separate sections exercise both orders without a catalog write between reads.
    totals = {
        "dates, review first": (nav(headers, "dates"), nav({}, "dates")),
        "places, workspace first": (nav({}, "places"), nav(headers, "places")),
        "summary, review first": (summary(headers), summary({})),
    }
    assert totals == {
        "dates, review first": (1, 3),
        "places, workspace first": (3, 1),
        "summary, review first": (1, 3),
    }


def test_camera_count_agrees(app_and_db):
    app, db = app_and_db
    c = app.test_client()
    with db.transaction():
        db.conn.execute("UPDATE photos SET camera_make=NULL,camera_model='EOS R5' WHERE id=1")
        db.conn.execute("UPDATE photos SET camera_make='Canon',camera_model='EOS R5' WHERE id=2")
        db.conn.execute("UPDATE photos SET camera_make='CANON',camera_model='EOS R6' WHERE id=3")
    view = {"version": 1, "source": {"kind": "library"}}
    data = c.post("/api/library/navigation", json=dict(section="cameras", view=view)).json
    nums = []
    for row in data["nodes"]:
        new = dict(view, choices=dict(cameras={"id": row["id"], "op": "exact"}))
        total = c.post("/api/library/resolve", json={"view": new}).json["total"]
        nums.append((row["id"], row["count"], total))
    assert nums
    assert [(key, count, n) for key, count, n in nums if count != n] == []


def test_library_select_all_follows_grants_and_filters_across_pages(shared):
    client, _, owner, photo, _ = shared
    assert set(post(client, view=view(), ids_only=True, page=2, size=1)["ids"]) == {1, 2, 3, photo}
    restricted = view(source={"kind": "imported", "id": owner})
    assert set(post(client, view=restricted, ids_only=True)["ids"]) == {1, 2, 3}
    narrowed = view(choices={"dates": {"op": "under", "id": "2026"}})
    assert post(client, view=narrowed, ids_only=True) == {"ids": [photo]}


@pytest.mark.parametrize("stacked", [False, True])
def test_library_photo_orders_and_position_use_same_source(shared, stacked):
    client, _, owner, photo, _ = shared
    for order in ("name_desc", "sharpness", "sharpness_asc"):
        data = post(client, view=view(), sort=order, stacks=stacked)
        ids = [row["id"] for row in data["photos"]]
        assert set(ids) == {1, 2, 3, photo}
        assert post(client, view=view(), sort=order, stacks=stacked, ids_only=True)["ids"] == ids
        assert post(client, view=view(), sort=order, stacks=stacked, size=1, anchor=ids[2])["page"] == 3
    restricted = view(source={"kind": "imported", "id": owner})
    for order in ("prediction_confidence", "prediction_confidence_asc"):
        rows = post(client, view=view(), sort=order, stacks=stacked)["photos"]
        assert {row["id"] for row in rows} == {1, 2, 3, photo}
        rows = post(client, view=restricted, sort=order, stacks=stacked)["photos"]
        assert {row["id"] for row in rows} == {1, 2, 3}


def test_library_picker_and_detail_scope_respect_grants_and_offline_photos(shared):
    client, _, owner, photo, sibling = shared
    year = view(choices={"dates": {"op": "under", "id": "2026"}})
    assert post(client, view=year, facet={"field": "extension"})["values"] == [{"value": ".jpg", "count": 1}]
    assert post(client, view=year, browse_rules=True)["rules"] == [
        {"field": "capture_period", "op": "under", "value": "2026", "workspace_id": owner},
    ]
    assert post(client, view=year, browse_rules=True, selection=[photo])["rules"][0]["value"] == [photo]
    for invalid in ([], [photo, sibling], [1]):
        result = client.post("/api/library/resolve", json=dict(view=year, selection=invalid, browse_rules=True))
        assert result.status_code == 400


def test_stacked_page_finds_hidden_anchor_and_total_in_one_read(shared):
    _, db, _, remote, hidden = shared
    with db.transaction():
        # The oldest and newest frames are duplicates. The oldest wins the
        # cover but the newest positions the card ahead of the middle frame.
        db.conn.executemany(
            "UPDATE photos SET timestamp=?, file_hash=?, flag=? WHERE id=?",
            [
                ("2025-01-01", "copy", "flagged", 1),
                ("2025-05-01", "", "none", 2),
                ("2025-09-01", "copy", "none", 3),
                ("2026-02-04", "copy", "none", remote),
            ],
        )
    statements = []
    db.conn.set_trace_callback(statements.append)
    try:
        page = db.library.page([], None, "date_desc", 1, 1, True, anchor=3)
    finally:
        db.conn.set_trace_callback(None)
    assert len(statements) == 1
    assert (page["card_total"], page["page"]) == (3, 2)
    assert [(row["id"], row["members"]) for row in page["photos"]] == [(1, [1, 3])]
    # The offline copy is a separate card. An invisible anchor cannot move
    # the page, even when the requested page is beyond the end.
    first = db.library.page([], None, "date_desc", 1, 1, True)
    assert first["photos"][0]["members"] == [remote]
    assert db.library.page([], None, "date_desc", 4, 1, True, anchor=hidden) == {
        "photos": [], "card_total": 3, "page": 4,
    }
    empty = [{"field": "photo_ids", "value": []}]
    assert db.library.page(empty, None, "date_desc", 1, 1, True) == {
        "photos": [], "card_total": 0, "page": 1,
    }


def test_stacked_pages_match_full_projection_across_sorts(shared):
    _, db, _, remote, _ = shared
    with db.transaction():
        db.conn.executemany(
            "UPDATE photos SET timestamp=?, flag=?, quality_score=?, rating=? WHERE id=?",
            [
                ("2026-02-04T00:00:01", "none", 0.9, 5, 1),
                (None, "none", 0.7, 4, 2),
                ("2026-02-04T00:00:00", "flagged", 0.1, 1, 3),
                ("2026-02-04T00:00:00", "none", 0.5, 4, remote),
            ],
        )
    repo = db.library.source()
    for sort in ("date", "date_desc", "name", "name_desc", "quality", "rating", "sharpness", "sharpness_asc"):
        full = repo.query_browse_stacks([], sort=sort, include_offline_folders=True)
        pages = [db.library.page([], None, sort, n, 2, True) for n in (1, 2)]
        assert [p["card_total"] for p in pages] == [3, 3]
        cards = pages[0]["photos"] + pages[1]["photos"]
        assert [(r["id"], r["members"]) for r in cards] == [
            (r["id"], list(map(int, r["_browse_stack_member_ids"].split(",")))) for r in full
        ]
        assert next(r["members"] for r in cards if r["id"] == 3) == [3, 1]


def test_library_uses_configured_stack_time_gap_and_cover_first_order(shared):
    client, db, owner, _, _ = shared
    with db.transaction():
        db.conn.execute("UPDATE photos SET timestamp='2025-10-01T05:00:00', quality_score=0 WHERE id=1")
        db.conn.execute("UPDATE photos SET timestamp='2025-10-01T05:00:08', quality_score=1 WHERE id=3")
    options = dict(view=view(rules=[{"field": "photo_ids", "value": [1, 3]}]), sort="date", group="day", stacks=True)
    assert post(client, **options)["card_total"] == 2
    db.catalog_settings.update(owner, config_overrides={"browse_stack_time_gap": 10})
    db.commit()
    data = post(client, **options)
    assert data["card_total"] == 1
    assert data["photos"][0]["id"] == 3
    assert post(client, **options, ids_only=True)["ids"] == [3, 1]
    assert post(client, **options, ids_only=True, covers_only=True)["ids"] == [3]


@pytest.mark.parametrize("group", ["", "day"])
@pytest.mark.parametrize("sort, lead", [
    ("date", {"timestamp": "2025-10-01T05:00:00", "filename": "b.jpg"}),
    ("date_desc", {"timestamp": "2025-10-01T05:00:01", "filename": "c.jpg"}),
    ("name", {"filename": "b.jpg"}),
    ("name_desc", {"filename": "c.jpg"}),
    ("rating", {"rating": 4, "filename": "c.jpg"}),
])
def test_a_stack_names_the_photo_that_places_it(shared, group, sort, lead):
    client, db, _, _, _ = shared
    with db.transaction():
        for photo, name, second, quality, rating in ((1, "b.jpg", 0, 1, 2), (3, "c.jpg", 1, 0, 4)):
            db.conn.execute(
                "UPDATE photos SET filename=?, timestamp=?, quality_score=?, rating=? WHERE id=?",
                (name, f"2025-10-01T05:00:0{second}", quality, rating, photo))
    photos = post(client, view=view(), sort=sort, group=group, stacks=True)["photos"]
    stack = next(row for row in photos if row["members"] == [1, 3])
    assert stack["id"] == 1
    assert stack["lead"] == lead
    assert not any("lead" in row for row in photos if len(row["members"]) < 2)


def test_retained_selection_is_limited_to_requested_visible_ids_in_scope(shared):
    client, _, _, remote, hidden = shared
    selected = [1, 2, remote, hidden]
    data = post(client, view=view(rules=[{"field": "photo_ids", "value": [1, 3, remote]}]), retain=selected)
    assert set(data["retained"]) == {1, remote}
    assert data["total"] == 3
    assert set(post(client, view=view(), retain=selected)["retained"]) == {1, 2, remote}


def test_library_paste_checks_for_a_drive_disconnected_during_composition(shared, monkeypatch):
    from web import photo_edit_recipes

    client, db, _, _, _ = shared
    compose = photo_edit_recipes._compose_bulk_targets

    def disconnect(*args, **kwargs):
        targets = compose(*args, **kwargs)
        with db.transaction():
            db.conn.execute("UPDATE folders SET status='missing' WHERE id=(SELECT folder_id FROM photos WHERE id=1)")
        return targets

    monkeypatch.setattr(photo_edit_recipes, "_compose_bulk_targets", disconnect)
    history = db.edit_history.list_recent()
    changes = db.pending_changes.list_all()
    res = client.post("/api/photos/edit-recipe/apply", json={
        "require_editable": True, "photo_ids": [1, 2], "recipe": {"rotation": 90},
    })
    assert res.status_code == 409
    assert res.get_json()["code"] == "photos_unavailable"
    assert not db.edits.get_photo_recipes([1, 2])
    assert db.edit_history.list_recent() == history
    assert db.pending_changes.list_all() == changes


@pytest.mark.parametrize("action,edit", [("rating", {"rating": 5}), ("color_label", {"color": "blue"})])
def test_inspector_marks_reach_offline_photos_and_refuse_hidden_ones(shared, action, edit):
    """A rating or a color label is a mark in the catalog, so an offline photo
    takes one. A photo outside the library still stops the whole edit."""
    client, db, _, offline, hidden = shared
    path = f"/api/batch/{action}"
    history = db.edit_history.list_recent()
    changes = db.pending_changes.list_all()
    response = client.post(path, json=dict(edit, photo_ids=[1, hidden], require_editable=True))
    assert response.status_code == 409
    assert response.get_json()["code"] == "photos_unavailable"
    assert db.edit_history.list_recent() == history
    assert db.pending_changes.list_all() == changes
    saved = client.post(path, json=dict(edit, photo_ids=[1, offline], require_editable=True))
    assert saved.get_json()["updated"] == 2


def test_inspector_mark_revision_ignores_only_drive_availability(shared):
    client, db, _, _, _ = shared
    ids = [1, 2]

    def inspect():
        return client.post("/api/library/inspector", json=dict(view=view(), selection=ids)).get_json()

    before = inspect()
    batch = dict(photo_ids=ids, inspector_revision=before["mark_revision"])
    # The mark revision cannot authorize changes to other metadata.
    assert client.post("/api/batch/keyword", json=dict(batch, name="Beach")).status_code == 409
    with db.transaction():
        db.conn.execute("UPDATE folders SET status='missing' WHERE id=(SELECT folder_id FROM photos WHERE id=1)")
    after = inspect()
    assert after["revision"] != before["revision"]
    assert after["mark_revision"] == before["mark_revision"]
    assert client.post("/api/batch/rating", json=dict(batch, rating=4)).get_json()["updated"] == 2
    with db.transaction():
        db.set_photo_location(1, db.get_or_create_text_location("Salt marsh"))
    stale = client.post("/api/batch/rating", json=dict(batch, rating=5))
    assert stale.status_code == 409
    assert stale.get_json()["code"] == "keywords_changed"
    assert [db.photos.get(pid)["rating"] for pid in ids] == [4, 4]


def test_library_edits_reject_a_missing_target_without_changing_other_callers(shared):
    client, db, _, offline, hidden = shared
    paste = {"photo_ids": [1, hidden], "recipe": {"rotation": 90}}
    url = "/api/photos/edit-recipe/apply"
    assert client.post(url, json={**paste, "require_editable": True}).status_code == 409
    assert not db.get_photo_edit_recipe(1)
    assert client.post(url, json=paste).get_json()["applied"] == [1]
    # A flag is a mark in the catalog. An offline photo takes one, and a photo outside the library does not.
    checked = {"flag": "rejected", "require_editable": True}
    assert client.post(f"/api/photos/{offline}/flag", json=checked).status_code == 200
    assert db.photos.get(offline)["flag"] == "rejected"
    assert client.post(f"/api/photos/{hidden}/flag", json=checked).status_code == 409


def test_grid_inspector_requires_a_nonempty_visible_selection_and_scopes_suggestions(shared):
    client, db, owner, offline, hidden = shared
    path = "/api/library/inspector"
    for selection in (None, [], [1, hidden], [True]):
        assert client.post(path, json=dict(view=view(), selection=selection)).status_code == 400
    imported = view(source={"kind": "imported", "id": owner})
    assert client.post(path, json=dict(view=imported, selection=[1, offline])).status_code == 400
    with db.transaction():
        for pid in (1, hidden):
            db.set_photo_location(pid, db.get_or_create_text_location(f"Wetland {pid}"))
    summary = client.post(path, json=dict(view=view(rules=[{"field": "photo_ids", "value": [1]}]), summary=True))
    assert [t["name"] for t in summary.get_json()["tags"] if t["type"] == "location"] == ["Wetland 1"]
    choices = client.get("/api/library/keyword-choices?type=location&q=wet").get_json()
    assert [c["name"] for c in choices] == ["Wetland 1"]
    assert not client.get("/api/library/keyword-choices?type=keyword&q=Wetland").get_json()
    inspected = client.post(path, json=dict(view=view(), selection=[1, 1, offline])).get_json()
    assert inspected["count"] == 2
    assert inspected["unlocated"] == 1
    assert not inspected["editable"]
    assert inspected["photo"] is None
    old = db.edit_history.list_recent()
    for action, edit in [("location/text", {"name": "Beach"}), ("keyword", {"name": "New tag"})]:
        response = client.post(f"/api/batch/{action}", json=dict(
            photo_ids=[1, offline], inspector_revision=inspected["revision"], **edit,
        ))
        assert response.status_code == 409
        assert response.get_json()["code"] == "photos_unavailable"
    assert db.edit_history.list_recent() == old


def test_grid_inspector_binds_location_fill_to_observed_photos_and_tags(shared):
    client, db, _, _, _ = shared
    ids = [1, 2, 3]
    with db.transaction():
        wetland = db.get_or_create_text_location("Wetland")
        db.set_photo_location(1, wetland)

    def inspect():
        return client.post("/api/library/inspector", json=dict(view=view(), selection=ids)).get_json()

    batch = dict(photo_ids=ids, inspector_revision=inspect()["revision"])
    with db.transaction():
        db.locations.clear_photo(1)
        db.set_photo_location(2, wetland)
    old = db.edit_history.list_recent()
    for action, edit in [("location/text", {"name": "Beach", "only_unlocated": True}),
                         ("keyword-remove", {"keyword_id": wetland}), ("keyword", {"name": "Another tag"}),
                         ("rating", {"rating": 5}), ("flag", {"flag": "flagged"}), ("color_label", {"color": "blue"})]:
        response = client.post(f"/api/batch/{action}", json={**batch, **edit})
        assert response.status_code == 409
        assert response.get_json()["code"] == "keywords_changed"
    assert db.edit_history.list_recent() == old
    batch["inspector_revision"] = inspect()["revision"]
    assert client.post("/api/batch/keyword", json=dict(batch, keyword_id=wetland)).status_code == 400
    response = client.post("/api/batch/location", json=dict(batch, keyword_id=wetland, only_unlocated=True))
    assert response.get_json()["updated"] == 2
    assert inspect()["unlocated"] == 0
    assert client.post("/api/undo").status_code == 200
    assert db.photo_keywords.photo_ids_tagged_with(wetland, ids) == {2}


def test_large_inspector_location_fill_checks_the_whole_selection_and_undoes_once(shared):
    client, db, _, _, _ = shared
    with db.transaction():
        ids = [
            photo_ingest.add_photo(
                db, folder_id=1, filename=f"field-{i}.jpg", extension=".jpg", file_size=1000 + i, file_mtime=1,
            )
            for i in range(5000)
        ]
        beach = db.get_or_create_text_location("Beach")
        marsh = db.get_or_create_text_location("Marsh")
        db.set_photo_location(ids[0], beach)

    def fill_request():
        observed = client.post("/api/library/inspector", json=dict(view=view(), selection=ids)).get_json()
        return dict(photo_ids=ids, keyword_id=marsh, only_unlocated=True, inspector_revision=observed["revision"])

    stale = fill_request()
    with db.transaction():
        db.set_photo_location(ids[-1], beach)
    old = db.edit_history.list_recent()
    response = client.post("/api/batch/location", json=stale)
    assert response.status_code == 409
    assert response.get_json()["code"] == "keywords_changed"
    assert db.edit_history.list_recent() == old
    assert not db.photo_keywords.photo_ids_tagged_with(marsh, ids)

    response = client.post("/api/batch/location", json=fill_request())
    assert response.get_json()["updated"] == len(ids) - 2
    assert db.photo_keywords.photo_ids_tagged_with(marsh, ids) == set(ids[1:-1])
    assert db.photo_keywords.photo_ids_tagged_with(beach, ids) == {ids[0], ids[-1]}
    assert client.post("/api/undo").status_code == 200
    assert not db.photo_keywords.photo_ids_tagged_with(marsh, ids)
    assert db.photo_keywords.photo_ids_tagged_with(beach, ids) == {ids[0], ids[-1]}


def _review_set(client, name, **target):
    preview = client.post("/api/library/preview", json=dict(action="collection", **target))
    assert preview.status_code == 200, preview.json
    created = client.post(
        "/api/library/collections", json=dict(action="collection", token=preview.json["token"], name=name)
    )
    assert created.status_code == 200, created.json
    return created.json


def test_review_setup_uses_catalog_state_without_probing_originals(shared, monkeypatch):
    from unittest.mock import Mock

    from services import library_actions

    client, db, _, remote, _ = shared
    storage = Mock(path=library_actions.os.path)
    storage.stat.return_value = Mock(st_size=1, st_mtime_ns=2, st_ino=3)
    monkeypatch.setattr(library_actions, "os", storage)
    made = _review_set(client, "All photos", view=view())
    assert db.library.review_members(made["collection"]) == [1, 2, 3, remote]
    storage.stat.assert_not_called()

    # Actions that use originals must still detect an on-disk change.
    token = client.post("/api/library/preview", json=dict(action="export", view=view(), selection=[1])).json["token"]
    storage.stat.assert_called_once()
    storage.stat.return_value = Mock(st_size=10, st_mtime_ns=20, st_ino=30)
    with pytest.raises(ValueError, match="changed"):
        library_actions.verify(db, token, "export")


def test_review_rechecks_catalog_changes_before_saving(shared):
    client, db, _, _, _ = shared
    token = client.post("/api/library/preview", json=dict(action="collection", view=view())).json["token"]
    with db.transaction():
        db.conn.execute("UPDATE photos SET file_size = 678 WHERE id=2")
    result = client.post("/api/library/collections", json=dict(action="collection", token=token, name="All photos"))
    assert result.status_code == 400 and "changed" in result.json["error"]
    assert not db.library.reviews(db.catalog_key)


def test_a_view_finds_the_review_set_made_from_all_of_it(shared):
    client, _, _, remote, _ = shared
    dated = view(choices={"dates": {"op": "under", "id": "2026"}})
    assert post(client, view=dated, tool="review")["review"] is None
    assert "review" not in post(client, view=dated)

    # A hand-picked subset is a review set of its own, never the view's.
    _review_set(client, "Two frames", view=dated, selection=[remote])
    assert post(client, view=dated, tool="review")["review"] is None

    total = post(client, view=dated)["total"]
    made = _review_set(client, "2026 · today", view=dated)
    found = post(client, view=dated, tool="review")["review"]
    assert (found["collection"], found["review"], found["name"]) == (made["collection"], made["review"], "2026 · today")
    assert found["count"] == total
    assert found["created"] > 0
    assert post(client, view=view(), tool="review")["review"] is None

    listed = {row["name"]: row for row in client.get("/api/library/views?reviews=1").json["reviews"]}
    assert listed["2026 · today"]["count"] == total
    assert listed["Two frames"]["count"] == 1
    assert listed["Two frames"]["created"] > 0

    # Starting again from the same view makes a second set, and the view offers the newer one.
    again = _review_set(client, "2026 · later", view=dated)
    assert post(client, view=dated, tool="review")["review"]["collection"] == again["collection"]


def test_a_reopened_snapshot_finds_the_review_set_made_from_it(shared):
    import json

    client, db, _, _, _ = shared
    catalog = client.get("/api/library/views").get_json()["catalog"]
    live = client.post("/api/library/views", json={
        "action": "create", "catalog": catalog, "name": "All", "view": view(),
    }).get_json()
    fixed = client.post("/api/library/views", json={
        "action": "snapshot", "catalog": catalog, "name": "Fixed",
        "saved_id": live["id"], "revision": 1,
    }).get_json()
    stored = json.loads(db.library.saved(fixed["id"])["definition"])
    # Opening a saved view in the Library adds the catalog and empty choices.
    made = _review_set(client, "Fixed · today", saved_id=fixed["id"],
                       view={**stored, "catalog": catalog, "choices": {}})
    found = post(client, saved_id=fixed["id"], tool="review")["review"]
    assert found["collection"] == made["collection"]


def test_a_deleted_review_set_is_no_longer_offered(shared):
    client, db, _, _, _ = shared
    made = _review_set(client, "Everything", view=view())
    assert post(client, view=view(), tool="review")["review"]["collection"] == made["collection"]
    with db.transaction():
        db.conn.execute("DELETE FROM collections WHERE id=?", (made["collection"],))
    assert post(client, view=view(), tool="review")["review"] is None
    # The next saved set clears the record of the deleted one.
    _review_set(client, "Everything again", view=view())
    assert db.conn.execute("SELECT COUNT(*) FROM library_review_sources").fetchone()[0] == 1


def test_catalog_reports_whether_review_tools_read_every_library_photo(shared):
    client, db, _, remote, _ = shared
    assert client.get("/api/library/views").json["tools_read_library"] is True
    _outside_photo_set(db, remote)
    assert client.get("/api/library/views").json["tools_read_library"] is False


def test_a_view_finds_its_review_set_however_the_definition_is_written(shared):
    client, db, _, _, _ = shared
    catalog = client.get("/api/library/views").json["catalog"]

    def save(action, name, definition):
        made = client.post(
            "/api/library/views", json=dict(action=action, catalog=catalog, name=name, view=definition)
        )
        assert made.status_code == 200, made.json
        return made.json["id"]

    def found(**target):
        review = post(client, tool="review", **target)["review"]
        return review and review["collection"]

    def opened(definition):
        """The view as the Library sends it once the saved view is open."""
        return {**definition, "catalog": catalog, "choices": definition.get("choices", {})}

    # A snapshot stores only its version and source. The first read sends the saved id alone.
    snapshot = save("snapshot", "Frozen", view())
    stored = post(client, saved_id=snapshot)["view"]
    assert "choices" not in stored and "catalog" not in stored
    made = _review_set(client, "Frozen · today", saved_id=snapshot, view=opened(stored))["collection"]
    assert found(saved_id=snapshot) == made
    assert found(saved_id=snapshot, view=opened(stored)) == made

    # A live saved view, read by id and then sent back with the defaults filled in.
    dated = {"dates": {"op": "under", "id": "2026"}}
    live = save("create", "Dated", view(choices=dated))
    made = _review_set(client, "Dated · today", saved_id=live)["collection"]
    assert found(saved_id=live, view=opened(view(choices=dated))) == made
    assert found(saved_id=live, view=view(choices=dated, rules=[], visual=None)) == made

    # An unsaved filtered view: key order, the catalog stamp and empty defaults change nothing.
    rule = {"field": "rating", "op": ">=", "value": 3}
    made = _review_set(client, "Rated · today", view=view(rules=[rule]))["collection"]
    reordered = {"rules": [dict(reversed(rule.items()))], "choices": {}, "catalog": catalog, **view()}
    assert found(view=reordered) == made
    assert found(view=view(rules={"mode": "all", "rules": [rule]})) == made
    assert found(view=view(rules={"rules": [rule]})) == made
    folder = db.conn.execute("SELECT folder_id FROM photos WHERE id=1").fetchone()[0]
    made = _review_set(client, "Folder · today", view=view(choices={"folders": {"op": "under", "id": folder}}))
    emptied = {"folders": {"op": "under", "id": folder, "exclude": []}}
    assert found(view=view(choices=emptied)) == made["collection"]
    # A different filter, or the same filter on another saved view, is another source.
    assert found(view=view(rules=[{**rule, "value": 4}])) is None
    assert found(view=view(rules={"mode": "any", "rules": [rule, {**rule, "value": 4}]})) is None
    assert found(saved_id=live, view=view(choices=dated, rules=[rule])) is None


def test_catalog_names_the_collection_that_holds_every_photo(shared):
    client, db, owner, _, _ = shared
    everything = db.conn.execute(
        "SELECT id FROM collections WHERE workspace_id=? AND name='All Photos'", (owner,)
    ).fetchone()[0]
    assert client.get("/api/library/views").json["whole_collection"] == everything
    # Its name is free to change. Rules that leave photos out no longer hold the library.
    with db.transaction():
        db.conn.execute("UPDATE collections SET name='Everything' WHERE id=?", (everything,))
    assert client.get("/api/library/views").json["whole_collection"] == everything
    with db.transaction():
        db.conn.execute(
            "UPDATE collections SET rules=? WHERE id=?",
            ('[{"field": "rating", "op": ">=", "value": 3}]', everything),
        )
    assert client.get("/api/library/views").json["whole_collection"] is None


@pytest.mark.parametrize(
    "model,expected",
    [
        (None, False),
        ({"name": "demo", "model_str": "demo"}, True),
        ({"name": "classifier", "model_type": "timm"}, False),
    ],
)
def test_summary_says_whether_the_active_model_can_search_by_description(shared, monkeypatch, model, expected):
    import models

    client, *_ = shared
    monkeypatch.setattr(models, "get_active_model", lambda: model)
    data = post(client, view=view())
    assert data["visual_search"] is expected
    assert data["model"] == (model["name"] if model else None)


@pytest.mark.parametrize(
    "name,message",
    [("", "Enter a name"), ("   ", "Enter a name"), ("x" * 121, "Enter a name up to 120 characters")],
)
def test_saving_a_view_says_whether_the_name_is_empty_or_too_long(shared, name, message):
    client, db, *_ = shared
    result = client.post(
        "/api/library/views",
        json={"action": "create", "catalog": db.library.catalog(), "name": name, "view": view()},
    )
    assert result.status_code == 400
    assert result.get_json()["error"] == message


def test_background_audit_respects_a_fixed_review(shared, monkeypatch):
    from wait import wait_for_job_via_client

    client, db, owner, remote, sibling = shared
    preview = client.post("/api/library/preview", json=dict(action="collection", view=view(), selection=[2]))
    result = client.post("/api/library/collections", json=dict(
        token=preview.json["token"], name="Review", action="collection"))
    review = result.json["review"]
    headers = {"X-Vireo-Review": review}
    untracked = client.post("/api/jobs/audit", headers=headers, json={"check": "untracked", "review": review})
    assert untracked.status_code == 400, untracked.json
    import audit

    seen = []
    monkeypatch.setattr(audit, "_photo_drift", lambda db, photo, folder: seen.append(photo["id"]))
    reply = client.post("/api/jobs/audit", headers=headers, json={"check": "all", "review": review})
    assert reply.status_code == 200, reply.json
    job = wait_for_job_via_client(client, reply.json["job_id"], wait_for_history=True)
    assert job["status"] == "completed", job
    assert set(job["result"]["counts"]) == {"drift", "gps", "clocks", "orphans", "subjects", "integrity"}
    assert seen == [2]
    assert job["config"]["review"] == result.json["review"]
    assert not db.audit.get_runs()


def test_keyword_manager_includes_independent_photos_and_excludes_hidden_siblings(shared):
    client, db, _, photo, sibling = shared
    place = db.get_or_create_text_location("Forest garden")
    unseen = db.get_or_create_text_location("Outside library")
    db.set_photo_location(photo, place)
    db.set_photo_location(sibling, unseen)
    db.commit()
    _outside_photo_set(db, photo)
    rows = {row["id"]: row for row in client.get("/api/keywords/identities?library=1").json}
    assert rows[place]["direct_photo_count"] == rows[place]["members"][0]["photo_count"] == 1
    assert unseen not in rows
    assert place not in {row["id"] for row in client.get("/api/keywords/identities").json}
    second = db.get_or_create_text_location("Garden")
    db.set_photo_location(1, second)
    db.commit()
    selection = {"keyword_ids": [place, second], "target_id": place}
    assert client.post("/api/keywords/merge-preview?library=1", json=selection).status_code == 200
    assert client.post("/api/keywords/merge-preview", json=selection).status_code == 400


def test_expanded_metadata_reads_only_visible_photos_and_skips_offline_sidecars(shared, monkeypatch):
    client, db, owner, offline, hidden = shared
    path = "/api/library/inspector"
    _outside_photo_set(db, offline)
    with db.transaction():
        db.conn.execute("""UPDATE photos SET exif_data='{"EXIF":{"ExposureMode":"Manual"}}' WHERE id=1""")
        db.conn.execute("UPDATE photos SET exif_data='invalid' WHERE id=?", (offline,))
    reads = []

    def sidecar(db, photo, result):
        reads.append(photo["id"])
        result.update(xmp_exists=True, xmp_keywords=["Field notes"])

    monkeypatch.setattr("web.photos._attach_photo_file_fields", sidecar)
    imported = view(source={"kind": "imported", "id": owner})
    assert client.post(path, json=dict(view=imported, metadata_id=offline)).status_code == 400
    assert client.post(path, json=dict(view=view(), metadata_id=hidden)).status_code == 400
    response = client.post(path, json=dict(view=view(), metadata_id=offline)).get_json()
    assert response["groups"] == {} and "xmp_exists" not in response
    assert not reads
    response = client.post(path, json=dict(view=view(), metadata_id=1)).get_json()
    assert response["groups"] == {"EXIF": {"ExposureMode": "Manual"}}
    assert response["xmp_keywords"] == ["Field notes"]
    assert reads == [1]
    with db.transaction():
        db.conn.execute("UPDATE folders SET status='ok'")
    response = client.post(path, json=dict(view=view(), metadata_id=offline))
    assert response.status_code == 200 and reads == [1, offline]


def test_folder_preparation_is_bound_to_selection_and_export_preview(app_and_db, tmp_path):
    from PIL import Image
    from wait import wait_for_job_via_client

    app, db = app_and_db
    client = app.test_client()
    Image.new("RGB", (200, 200), "navy").save(tmp_path / "bird1.jpg")
    db.conn.execute("UPDATE folders SET path=? WHERE id=1", (str(tmp_path),))
    db.commit()
    manifest = client.post("/api/library/preview", json=dict(view=view(), selection=[1], action="export")).json
    body = {"library_manifest": manifest["token"], "destination": str(tmp_path / "out")}
    start = client.post("/api/jobs/prepare-export", json={**body, "mode": "best"})
    assert start.status_code == 200, start.json
    prepared = wait_for_job_via_client(client, start.json["job_id"])
    assert prepared["status"] == "completed", prepared
    selected = prepared["result"]["selected"]
    assert list(selected) == ["1"]
    url = "/api/jobs/export"
    assert client.post(url + "/preflight", json={**body, "prepared_views": {"2": None}}).status_code == 409
    body["prepared_views"] = selected
    check = client.post(url + "/preflight", json=body)
    assert check.status_code == 200, check.json
    assert client.post(url, json={**body, "prepared_views": {}}).status_code == 409
    job = client.post(url, json=body)
    assert job.status_code == 200, job.json
    result = wait_for_job_via_client(client, job.json["job_id"])
    assert (tmp_path / "out" / "bird1.jpg").exists(), result


def test_folder_comparison_keeps_every_frame_when_one_cannot_be_measured(app_and_db, monkeypatch, tmp_path):
    from services import folder_publication

    _, db = app_and_db
    monkeypatch.setattr(folder_publication, "_groups", lambda *args: [[1, 2]])

    unreadable = {2}

    def compare(self, entry):
        self.unreliable.update(unreadable)
        return entry["photos"][:1]

    monkeypatch.setattr(folder_publication.Publication, "choose", compare)

    def selected():
        result = folder_publication.prepare(db, str(tmp_path), str(tmp_path), [1, 2], True,
                                            lambda: None, lambda *args: None)
        return set(result["selected"])

    assert selected() == {"1", "2"}
    unreadable.clear()
    assert selected() == {"1"}


def test_folder_comparison_keeps_every_frame_when_one_was_not_measured(app_and_db, monkeypatch, tmp_path):
    from services import folder_publication

    _, db = app_and_db
    monkeypatch.setattr(folder_publication, "_groups", lambda *args: [[1, 2]])

    missing = ["Animal detector not installed"]

    def compare(self, entry):
        for reason in missing:
            self.unmeasured[reason] += 1
        return entry["photos"][:1]

    monkeypatch.setattr(folder_publication.Publication, "choose", compare)

    def selected():
        result = folder_publication.prepare(db, str(tmp_path), str(tmp_path), [1, 2], True,
                                            lambda: None, lambda *args: None)
        return set(result["selected"])

    assert selected() == {"1", "2"}
    missing.clear()
    assert selected() == {"1"}


def test_archive_tracking_exposes_only_selected_visible_folder_paths(shared):
    client, db, _, remote, _ = shared
    first = db.photos.get(1)["folder_id"]
    other = db.photos.get(remote)["folder_id"]
    hidden = workspace_folders.add_folder(db, "/not-in-library", name="Private", link_to_workspace=False)
    choice = {"id": [first, other], "op": "under", "exclude": [hidden]}
    grid = post(client, view=view(choices={"folders": choice}), tool="browse")
    assert grid["folder_paths"] == {str(first): db.folders.get(first)["path"], str(other): "/extras"}
    assert grid["archive_version"] == client.get("/api/library/views?activity=1").get_json()["archive_version"]
    assert "folder_paths" not in post(client, view=view(), tool="browse")


def test_exposure_uses_catalog_values_before_embedded_fallback(shared):
    client, db, *_ = shared
    with db.transaction():
        db.conn.execute("""UPDATE photos SET iso=100, focal_length=NULL,
                           exif_data='{"EXIF":{"ISO":3200,"FocalLength":400}}' WHERE id=1""")
    photo = post(client, view=view(), photo_id=1)
    assert photo["iso"] == 100
    assert photo["focal_length"] == 400
    with db.transaction():
        db.conn.execute("UPDATE photos SET exif_data='damaged' WHERE id=1")
    photo = post(client, view=view(), photo_id=1)
    assert photo["iso"] == 100
    assert photo["focal_length"] is None
