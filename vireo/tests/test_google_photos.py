"""Real catalog and export pipeline, with a simulated Google credential store and HTTPS API."""

import contextlib
import json
import sqlite3
import threading
from urllib.parse import parse_qs, urlsplit

import config
import google_photos as provider
import pytest
from PIL import Image
from services import google_publication, publication_rules
from wait import wait_for_job_via_client


@pytest.fixture
def connected(client_with_photo, monkeypatch):
    app, db, pid = client_with_photo
    client = app.test_client()
    schedule = app.extensions["publishing_schedule"]
    google = schedule.google
    google.save(dict(connection="test", profile="profile", email="owner@example.org", albums={}, rules=[]))
    monkeypatch.setattr(google, "token", lambda connection: "access")
    events = []

    def request(url, **kwargs):
        assert kwargs["token"] == "access"
        if url.endswith("/albums"):
            events.append(("album", kwargs["json"]["album"]["title"]))
            return {"id": "album-A"}
        if url.endswith("/uploads"):
            events.append(("bytes", kwargs["data"].read()))
            return {"uploadToken": "private-upload"}
        assert url.endswith("/mediaItems:batchCreate")
        events.append(("create", kwargs["json"]))
        return {"newMediaItemResults": [{"mediaItem": {"id": "remote-photo"}}]}

    monkeypatch.setattr(provider, "_request", request)
    monkeypatch.setattr(config, "get_export_presets", lambda: [
        {"name": "Main", "settings": {"format": "jpg", "quality": 92, "metadata_fields": ["location"]}},
    ])
    return client, db, pid, schedule, events


def preview(client, body):
    response = client.post("/api/google-photos/preview", json=body)
    assert response.status_code == 200, response.json
    return response.json


def send(client, body):
    plan = preview(client, body)
    start = client.post("/api/jobs/google-photos", json={**body, "revision": plan["revision"]})
    assert start.status_code == 200, start.json
    return wait_for_job_via_client(client, start.json["job_id"])


def test_preview_stays_available_during_nas_transfer(connected):
    from testing.waits import synchronization_timeout
    from wait import wait_for_job_via_runner

    client, db, pid, _, events = connected
    body = {"photo_ids": [pid], "album": "Birds", "metadata_fields": []}
    with contextlib.closing(sqlite3.connect(db._db_path)) as observer:
        before = observer.execute("PRAGMA data_version").fetchone()
        expected = preview(client, body)
        assert observer.execute("PRAGMA data_version").fetchone() == before
    runner = client.application._job_runner
    release = threading.Event()
    transfer, _, _ = runner.start_singleton(
        "send-to-nas", lambda job: release.wait(synchronization_timeout(30)),
        singleton_key="archive", workspace_id=db.catalog_key, exclusive_workspace=True,
    )
    try:
        assert preview(client, body) == expected
        # The upload itself still waits for the transfer.
        blocked = client.post("/api/jobs/google-photos", json={**body, "revision": expected["revision"]})
        assert blocked.status_code == 409
        assert blocked.json["code"] == "workspace_busy"
    finally:
        release.set()
        assert wait_for_job_via_runner(runner, transfer)["status"] == "completed"
    assert events == []


def test_review_and_publish_exact_gps(connected, tmp_path):
    from metadata import exiftool_available, extract_metadata

    if not exiftool_available():
        pytest.skip("ExifTool required for writing metadata")
    client, db, pid, _, events = connected
    with db.transaction():
        db.conn.execute("UPDATE photos SET latitude=-22.91234, longitude=-43.12345 WHERE id=?", (pid,))
    targets = dict(view={"version": 1, "source": {"kind": "library"}}, action="export", selection=[pid])
    manifest = client.post("/api/library/preview", json=targets).json
    body = dict(library_manifest=manifest["token"], album="Brazil", **publication_rules.presets()["Main"])
    data = preview(client, body)
    assert data["new"] == 1 and data["gps"] == 1 and not events
    assert data["gps_by_state"]["new"] == 1
    assert len(data["filenames"]["new"]) == 1 and "/" not in data["filenames"]["new"][0]
    assert client.post("/api/jobs/google-photos", json={**body, "album": "Other",
                                                       "revision": data["revision"]}).status_code == 409
    job = send(client, body)
    assert job["status"] == "completed", job
    assert [e[0] for e in events] == ["album", "bytes", "create"]
    path = str(tmp_path / "sent.jpg")
    (tmp_path / "sent.jpg").write_bytes(events[1][1])
    assert extract_metadata([path])[path]["Composite"]["GPSPosition"] == "-22.91234 -43.12345"
    assert events[2][1]["albumId"] == "album-A"
    assert "private-upload" not in json.dumps(job)
    history = client.get(f"/api/photos/{pid}/exports").json
    assert history["exports"] == []
    assert history["publications"][0]["details"]["media_id"] == "remote-photo"
    assert "private-upload" not in json.dumps(history)
    assert client.post("/api/jobs/google-photos", json={**body, "revision": data["revision"]}).status_code == 409


def test_dedup_and_explicit_changed_copy(connected, tmp_path):
    client, db, pid, _, events = connected
    body = dict(photo_ids=[pid, pid], max_size=500, album="Trip")
    assert send(client, body)["result"]["uploaded"] == 1
    assert preview(client, body)["sent"] == 1
    assert send(client, body)["result"]["uploaded"] == 0
    body["max_size"] = 400
    assert preview(client, body)["changed"] == 1
    assert send(client, body)["result"]["uploaded"] == 0
    assert send(client, dict(body, include_changed=True))["result"]["uploaded"] == 1
    assert len(events) == 5 and events[0] == ("album", "Trip")
    (tmp_path / "out.jpg").write_bytes(events[3][1])
    with Image.open(tmp_path / "out.jpg") as photo:
        assert photo.size == (400, 300)
    assert preview(client, {**body, "album": "Other"})["new"] == 1
    assert not db.photo_exports.records(pid)


def test_unknown_result_is_never_automatically_retried(connected, monkeypatch):
    client, db, pid, schedule, events = connected

    def lost(*args):
        raise provider.Unconfirmed("Check Google Photos.")

    monkeypatch.setattr(schedule.google, "create", lost)
    body = dict(photo_ids=[pid])
    assert send(client, body)["status"] == "failed"
    assert db.photo_exports.publications(pid)[0]["status"] == "unconfirmed"
    assert preview(client, body)["uncertain"] == 1
    assert send(client, dict(body, include_changed=True))["result"]["uploaded"] == 0
    assert len(events) == 1


def test_paused_upload_releases_queue_and_rechecks_history(connected):
    client, db, pid, schedule, events = connected
    google = schedule.google
    plan = google_publication.prepare(db, google, schedule.media, dict(photo_ids=[pid], album="Trip"))
    pauses = [True]
    parked = []

    def checkpoint():
        if parked:
            return
        # Parked: another album or rule must be able to take the slot.
        assert not google.delivery.locked()
        other = google_publication.deliver(db, google, plan, changed=False, checkpoint=lambda: None,
                                           progress=lambda *args: None)
        parked.append(other)

    def paused():
        return pauses.pop() if pauses else False

    result = google_publication.deliver(db, google, plan, changed=False, checkpoint=checkpoint,
                                        progress=lambda *args: None, paused=paused)
    assert parked[0]["uploaded"] == 1
    assert result["uploaded"] == 0 and result["skipped"] == 1
    assert [e[0] for e in events] == ["album", "bytes", "create"]
    assert not google.delivery.locked()


def test_rules_require_consent_wait_recheck_and_stop(connected, monkeypatch):
    client, db, pid, schedule, events = connected
    monkeypatch.setattr(schedule.runner(), "is_cancelled", lambda _: False)
    monkeypatch.setattr(schedule.runner(), "push_event", lambda *args: None)
    url = "/api/google-photos/rules"
    body = dict(connection="test", source="five", album="Favorites", preset="Main")
    plan = client.post(url, json=body).json
    assert plan["count"] == 0 and not schedule.google.read()["rules"]
    assert client.post(url, json={**body, "revision": plan["revision"]}).json["ok"]
    rule = schedule.google.read()["rules"][0]

    def run():
        ready = schedule.ready(db, rule, schedule.google.read())
        return schedule.run(db, {"id": "test"}, rule, ready)

    for rating in (5, 3, 5):
        with db.transaction():
            db.photo_review.set_rating(pid, rating)
        assert run()["noop"] and not events
    assert run()["uploaded"] == 1
    assert run()["noop"] and len(events) == 3
    action = dict(connection="test", id=rule["id"])
    assert client.post(url, json={**action, "action": "pause"}).json["ok"]
    assert not schedule.google.read()["rules"][0]["enabled"]
    assert client.post(url, json={**action, "action": "remove"}).json["ok"]
    assert not schedule.google.read()["rules"]


def test_oauth_pkce_callback_and_refresh(app_and_db, monkeypatch):
    app, _ = app_and_db
    client = app.test_client()
    google = app.extensions["publishing_schedule"].google
    store = {}

    def secret(key, value=None, *, remove=False):
        if remove:
            del store[key]
        if value:
            store[key] = value
        return store.get(key, {})

    def request(url, **kwargs):
        if url.endswith("userinfo"):
            return {"sub": "opaque", "email": "owner@example.org"}
        form = kwargs["data"]
        if form.get("grant_type") == "refresh_token":
            assert form["refresh_token"] == "refresh-key"
            return {"access_token": "renewed", "expires_in": 3600}
        assert form["code"] == "browser-code" and len(form["code_verifier"]) >= 43
        return {"access_token": "access-key", "refresh_token": "refresh-key", "scope": provider.SCOPE}

    monkeypatch.setattr(provider, "_secret", secret)
    monkeypatch.setattr(provider, "_request", request)
    url = "/api/google-photos/oauth/"
    start = client.post(url + "start", json={"client_id": "123.apps.googleusercontent.com",
                                            "client_secret": "desktop-key"}).json
    query = parse_qs(urlsplit(start["authorize_url"]).query)
    assert query["code_challenge_method"] == ["S256"]
    assert query["scope"] == ["openid email " + provider.SCOPE]
    assert "desktop-key" not in str(start)
    body = {"attempt": start["attempt"]}
    assert not client.post(url + "finish", json=body).json["done"]
    assert client.get(provider.CALLBACK + "?state=google-photos-wrong&code=no").status_code == 400
    callback = provider.CALLBACK + "?state=" + query["state"][0] + "&code=browser-code"
    app.config["BROWSER_AUTH_ENABLED"] = True
    external = app.test_client()
    result = external.get(callback, headers={"Sec-Fetch-Site": "cross-site"})
    assert result.status_code == 200 and "Set-Cookie" not in result.headers
    assert result.cache_control.no_store and "browser-code" not in result.text
    assert external.get(callback).status_code == 400
    assert external.post(url + "finish", json=body).status_code == 401
    app.config["BROWSER_AUTH_ENABLED"] = False
    assert client.post(url + "finish", json=body).json["done"]
    for token in ("desktop-key", "access-key", "refresh-key", "browser-code"):
        assert token not in google.path.read_text()
    assert google.token(google.read()["connection"]) == "renewed"
    assert client.post(url + "disconnect", json={}).json["ok"]
    assert not store and not client.get("/api/google-photos").json["connected"]


@pytest.mark.parametrize("source", ["view", "collection", "highlights"])
def test_rule_sources_and_excluding_current_matches(connected, source):
    from services import keyword_tagging

    client, db, pid, schedule, events = connected
    with db.transaction():
        if source == "view":
            row = db.library.create("Trip", json.dumps({"version": 1, "source": {"kind": "library"}}),
                                    "2026-12-25T12:00:00Z")
            source = f"view-{row['id']}"
        elif source == "collection":
            key = db.collections.add("Trip", json.dumps([{"field": "photo_ids", "value": [pid]}]))
            source = f"collection-{key}"
        else:
            keyword_tagging.tag_photo(db, pid, db.keywords.add("American Robin", is_species=True))
            db.species_curation.set_global_representative("American Robin", pid)
    url = "/api/google-photos/rules"
    body = dict(connection="test", source=source, preset="Main")
    assert source in client.get("/api/google-photos?settings=1").json["sources"]
    plan = client.post(url, json=body).json
    assert plan["count"] == 1, plan
    attempted = {**body, "revision": plan["revision"], "include_existing": True}
    assert client.post(url, json=attempted).status_code == 409
    assert client.post(url, json={**body, "revision": plan["revision"]}).json["ok"]
    account = schedule.google.read()
    rule = account["rules"][0]
    assert rule["excluded"] == [pid]
    assert not schedule.ready(db, rule, account)
    assert not schedule.ready(db, rule, account)
    with db.transaction():
        db.photo_review.set_flag(pid, "rejected")
    assert publication_rules.matches(db, rule, schedule.visual) == []
    assert not events


def test_view_rule_survives_cosmetic_edits_but_not_a_new_definition(connected):
    client, db, pid, schedule, _ = connected
    library = {"version": 1, "source": {"kind": "library"}}
    with db.transaction():
        view = db.library.create("Trip", json.dumps(library), "2026-12-25T12:00:00Z")
    body = dict(connection="test", source=f"view-{view['id']}", preset="Main")
    url = "/api/google-photos/rules"
    plan = client.post(url, json=body).json
    assert client.post(url, json={**body, "revision": plan["revision"]}).json["ok"]
    rule = schedule.google.read()["rules"][0]
    with db.transaction():
        view = db.library.update({**view, "name": "Renamed", "group_name": "Trips", "pin_order": 1},
                                 view["revision"], "2026-12-25T13:00:00Z")
    assert view["revision"] == 2
    assert publication_rules.matches(db, rule, schedule.visual) == [pid]
    with db.transaction():
        db.library.update({**view, "definition": json.dumps({**library, "filters": {"rating_min": 5}})},
                          view["revision"], "2026-12-25T14:00:00Z")
    with pytest.raises(ValueError, match="photo source changed"):
        publication_rules.matches(db, rule, schedule.visual)


def test_scheduler_launches_only_for_ready_matches(connected, monkeypatch):
    client, db, pid, schedule, events = connected
    monkeypatch.setattr(schedule, "schedule", lambda: None)
    jobs = []
    start = schedule.runner().start_singleton

    def launch(*args, **kwargs):
        jobs.append(start(*args, **kwargs)[0])

    monkeypatch.setattr(schedule.runner(), "start_singleton", launch)
    with db.transaction():
        db.photo_review.set_rating(pid, 5)
    body = dict(connection="test", source="five", preset="Main", include_existing=True)
    url = "/api/google-photos/rules"
    plan = client.post(url, json=body).json
    assert client.post(url, json={**body, "revision": plan["revision"]}).json["ok"]
    schedule.tick()
    assert not jobs and not events
    schedule.tick()
    assert len(jobs) == 1
    job = wait_for_job_via_client(client, jobs[0])
    assert job["status"] == "completed", job
    assert [e[0] for e in events] == ["bytes", "create"]
    schedule.tick()
    assert len(jobs) == 1


def test_account_switch_invalidates_approval(connected):
    client, _, pid, schedule, events = connected
    body = dict(photo_ids=[pid], album="Trip")
    approved = preview(client, body)
    schedule.google.save(dict(connection="different", profile="other", email="owner@example.org", albums={}, rules=[]))
    response = client.post("/api/jobs/google-photos", json={**body, "revision": approved["revision"]})
    assert response.status_code == 409 and not events


@pytest.mark.parametrize(("code", "uncertain"), [(400, False), (401, False), (429, False), (503, True), (200, True)])
def test_google_commit_errors_hide_credentials(monkeypatch, tmp_path, code, uncertain):
    google = provider.GooglePhotos(str(tmp_path / "config.json"))

    def request(method, url, **options):
        assert method == "POST" and url.endswith("mediaItems:batchCreate")
        assert not options["allow_redirects"]
        assert options["headers"]["Authorization"] == "Bearer secret-access"
        response = provider.requests.Response()
        response.status_code = code
        response._content = b'{"error":"secret-upload-token"}'
        return response

    monkeypatch.setattr(provider.requests, "request", request)
    with pytest.raises(provider.GoogleError) as exc:
        google.create("secret-access", "album", "secret-upload-token", "bird.jpg")
    assert isinstance(exc.value, provider.Unconfirmed) is uncertain
    assert "secret" not in str(exc.value)


def test_species_comparison_rechecks_live_album_before_upload_and_restore(connected, monkeypatch):
    client, db, pid, schedule, events = connected
    google = schedule.google
    with db.transaction():
        taxon = db.conn.execute("INSERT INTO taxa (name,common_name,rank) VALUES ('Testus rubra','Red bird','species')").lastrowid
        keyword = db.keywords.add("Red bird", is_species=True)
        db.conn.execute("UPDATE keywords SET taxon_id=? WHERE id=?", (taxon, keyword))
        db.conn.execute("INSERT INTO photo_keywords(photo_id,keyword_id) VALUES (?,?)", (pid, keyword))
    google.save({**google.read(), "albums": {"profile": {"Brazil": "album-A"}}, "album_access": True})
    remote = set()
    monkeypatch.setattr(google, "album_items", lambda conn, album: remote.copy())
    source = dict(view={"version": 1, "source": {"kind": "library"}})
    request = dict(library_source=source, album="Brazil", connection="test")

    def compare():
        return client.post("/api/google-photos/compare", json=request).json

    def review():
        data = compare()
        assert [(row["state"], row["photo_id"]) for row in data["rows"]] == [("missing", pid)], data
        manifest = client.post("/api/library/preview", json={**source, "action": "export", "selection": [pid]}).json
        return dict(comparison={**request, "revision": data["revision"]},
                    library_manifest=manifest["token"], album="Brazil")

    body = review()
    plan = preview(client, body)
    assert plan["new"] == 1 and not events
    remote.add("another-item")
    assert client.post("/api/jobs/google-photos", json={**body, "revision": plan["revision"]}).status_code == 409
    assert not events
    remote.clear()
    assert send(client, body)["result"]["uploaded"] == 1
    remote.add("remote-photo")
    assert compare()["rows"][0]["state"] == "uploaded"
    remote.clear()
    assert preview(client, dict(photo_ids=[pid], album="Brazil"))["sent"] == 1
    again = review()
    assert preview(client, again)["removed"] == 1
    assert send(client, again)["result"]["uploaded"] == 0
    assert send(client, {**review(), "restore_removed": True})["result"]["uploaded"] == 1
    assert [event[0] for event in events] == ["bytes", "create", "bytes", "create"]
