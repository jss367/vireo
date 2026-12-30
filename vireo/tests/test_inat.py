import os
import sys
import threading

import pytest
from testing.waits import synchronization_timeout

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

from db import Database
from services import photo_ingest, workspace_folders


@pytest.fixture
def db(tmp_path):
    d = Database(str(tmp_path / "test.db"))
    ws_id = d.catalog_key
    d.commit()
    d.verify_catalog_key(ws_id)
    return d


def test_inat_submissions_table_exists(db):
    """The inat_submissions table should exist after DB init."""
    row = db.conn.execute(
        "SELECT name FROM sqlite_master WHERE type='table' AND name='inat_submissions'"
    ).fetchone()
    assert row is not None


def test_record_inat_submission(db):
    fid = workspace_folders.add_folder(db, '/photos', name='photos')
    pid = photo_ingest.add_photo(db, folder_id=fid, filename='bird.jpg', extension='.jpg',
                       file_size=1000, file_mtime=1.0, timestamp='2024-06-01T10:00:00')
    db.inat.record_submission(pid, 123456, "https://www.inaturalist.org/observations/123456")
    db.commit()
    subs = db.inat.get_submissions([pid])
    assert len(subs) == 1
    assert subs[pid]['observation_id'] == 123456
    assert subs[pid]['observation_url'] == "https://www.inaturalist.org/observations/123456"


def test_get_inat_submissions_empty(db):
    subs = db.inat.get_submissions([999])
    assert subs == {}


def test_inat_submission_cascades_on_photo_delete(db):
    fid = workspace_folders.add_folder(db, '/photos', name='photos')
    pid = photo_ingest.add_photo(db, folder_id=fid, filename='bird.jpg', extension='.jpg',
                       file_size=1000, file_mtime=1.0, timestamp='2024-06-01T10:00:00')
    db.inat.record_submission(pid, 111, "https://www.inaturalist.org/observations/111")
    db.commit()
    db.conn.execute("DELETE FROM photos WHERE id = ?", (pid,))
    db.conn.commit()
    row = db.conn.execute("SELECT * FROM inat_submissions WHERE photo_id = ?", (pid,)).fetchone()
    assert row is None


from unittest.mock import MagicMock, patch


def test_validate_token_success():
    from inat import validate_token
    mock_resp = MagicMock()
    mock_resp.status_code = 200
    mock_resp.json.return_value = {"login": "birder42"}
    with patch("inat.requests.get", return_value=mock_resp) as mock_get:
        result = validate_token("fake-token")
        assert result == {"login": "birder42"}
        mock_get.assert_called_once()


def test_validate_token_invalid():
    from inat import validate_token
    mock_resp = MagicMock()
    mock_resp.status_code = 401
    with patch("inat.requests.get", return_value=mock_resp):
        result = validate_token("bad-token")
        assert result is None


@pytest.mark.parametrize("status_code", [429, 500])
def test_validate_token_surfaces_non_auth_api_errors(status_code):
    from inat import InatApiError, validate_token
    mock_resp = MagicMock(status_code=status_code, text="try again later")

    with patch(
        "inat.requests.get", return_value=mock_resp,
    ), pytest.raises(InatApiError, match=rf"API error \({status_code}\)"):
        validate_token("valid-token")


def test_validate_token_rejects_invalid_success_response():
    from inat import InatApiError, validate_token
    mock_resp = MagicMock(status_code=200)
    mock_resp.json.return_value = []

    with patch(
        "inat.requests.get", return_value=mock_resp,
    ), pytest.raises(InatApiError, match="invalid token-validation response"):
        validate_token("valid-token")


def test_validate_token_wraps_connection_errors():
    import requests
    from inat import InatApiError, validate_token

    with patch(
        "inat.requests.get",
        side_effect=requests.ConnectionError("network unavailable"),
    ), pytest.raises(InatApiError, match="Could not contact iNaturalist"):
        validate_token("token")


def test_create_observation_success():
    from inat import create_observation
    mock_resp = MagicMock()
    mock_resp.status_code = 200
    mock_resp.json.return_value = [{"id": 99999, "uri": "https://www.inaturalist.org/observations/99999"}]
    with patch("inat.requests.post", return_value=mock_resp) as mock_post:
        obs = create_observation(
            token="fake-token",
            taxon_name="Cardinalis cardinalis",
            observed_on="2024-06-01",
            latitude=38.9,
            longitude=-77.0,
            positional_accuracy=30,
            description="Test obs",
            geoprivacy="open",
        )
        assert obs["id"] == 99999
        mock_post.assert_called_once()
        assert mock_post.call_args.kwargs["json"]["observation"]["positional_accuracy"] == 30


def test_create_observation_auth_error():
    from inat import InatAuthError, create_observation
    mock_resp = MagicMock()
    mock_resp.status_code = 401
    mock_resp.text = "Unauthorized"
    with patch("inat.requests.post", return_value=mock_resp), pytest.raises(InatAuthError):
        create_observation(token="bad", taxon_name="Test")


def test_upload_photo_success():
    from inat import upload_photo
    mock_resp = MagicMock()
    mock_resp.status_code = 200
    mock_resp.json.return_value = {"id": 55555}
    with patch("inat.requests.post", return_value=mock_resp), patch("builtins.open", MagicMock()):
        result = upload_photo("fake-token", 99999, "/path/to/photo.jpg")
        assert result["id"] == 55555


def test_submit_observation_success():
    from inat import submit_observation
    uri = "https://inaturalist.ca/observations/88888"
    with patch("inat.create_observation", return_value={"id": 88888, "uri": uri}) as mock_create:
        with patch("inat.upload_photo", return_value={"id": 1}) as mock_upload:
            obs_id, obs_url = submit_observation(
                token="fake-token",
                photo_path="/path/to/photo.jpg",
                taxon_name="Cardinalis cardinalis",
            )
            assert obs_id == 88888
            assert obs_url == uri
            mock_create.assert_called_once()
            mock_upload.assert_called_once_with("fake-token", 88888, "/path/to/photo.jpg")


def test_submit_observation_reports_partial_upload_failure():
    from inat import InatApiError, InatPartialUploadError, submit_observation
    with patch(
        "inat.create_observation",
        return_value={"id": 88888, "uri": "https://www.inaturalist.org/observations/88888"},
    ):
        with patch("inat.upload_photo", side_effect=InatApiError("Photo upload failed (500): boom")):
            with pytest.raises(InatPartialUploadError) as exc:
                submit_observation(
                    token="fake-token",
                    photo_path="/path/to/photo.jpg",
                    taxon_name="Cardinalis cardinalis",
                )

    assert exc.value.observation_id == 88888
    assert exc.value.observation_url == "https://www.inaturalist.org/observations/88888"
    assert "without a photo" in str(exc.value)


def test_submit_observation_wraps_request_exception_as_partial_upload():
    """A requests.Timeout / ConnectionError during upload_photo after
    create_observation succeeded must surface as InatPartialUploadError so the
    recovery observation_url is not lost."""
    import requests as _requests
    from inat import InatPartialUploadError, submit_observation
    with patch(
        "inat.create_observation",
        return_value={"id": 77777, "uri": "https://www.inaturalist.org/observations/77777"},
    ):
        with patch(
            "inat.upload_photo",
            side_effect=_requests.ConnectionError("connection reset by peer"),
        ):
            with pytest.raises(InatPartialUploadError) as exc:
                submit_observation(
                    token="fake-token",
                    photo_path="/path/to/photo.jpg",
                    taxon_name="Cardinalis cardinalis",
                )

    assert exc.value.observation_id == 77777
    assert exc.value.observation_url == "https://www.inaturalist.org/observations/77777"
    assert "without a photo" in str(exc.value)
    assert "connection reset by peer" in str(exc.value)


def test_submit_observation_wraps_timeout_as_partial_upload():
    """A requests.Timeout during upload_photo should also become a partial-upload
    error so the caller can surface observation_url in the response."""
    import requests as _requests
    from inat import InatPartialUploadError, submit_observation
    with patch(
        "inat.create_observation",
        return_value={"id": 66666, "uri": "https://www.inaturalist.org/observations/66666"},
    ):
        with patch("inat.upload_photo", side_effect=_requests.Timeout("read timed out")):
            with pytest.raises(InatPartialUploadError) as exc:
                submit_observation(
                    token="fake-token",
                    photo_path="/path/to/photo.jpg",
                    taxon_name="Cardinalis cardinalis",
                )

    assert exc.value.observation_id == 66666
    assert exc.value.observation_url == "https://www.inaturalist.org/observations/66666"
    assert "without a photo" in str(exc.value)


def test_submit_observation_wraps_auth_error_as_partial_upload():
    """If the token expires between create_observation and upload_photo,
    upload_photo raises InatAuthError. Because that's not a subclass of
    InatApiError, it used to skip the partial-upload wrap and cause /api/inat/submit
    to return a plain 401 without observation_url — losing the recovery link for
    the observation that already exists on iNaturalist."""
    from inat import InatAuthError, InatPartialUploadError, submit_observation
    with patch(
        "inat.create_observation",
        return_value={"id": 55555, "uri": "https://www.inaturalist.org/observations/55555"},
    ):
        with patch(
            "inat.upload_photo",
            side_effect=InatAuthError("iNaturalist token is invalid or expired."),
        ):
            with pytest.raises(InatPartialUploadError) as exc:
                submit_observation(
                    token="fake-token",
                    photo_path="/path/to/photo.jpg",
                    taxon_name="Cardinalis cardinalis",
                )

    assert exc.value.observation_id == 55555
    assert exc.value.observation_url == "https://www.inaturalist.org/observations/55555"
    assert "without a photo" in str(exc.value)
    assert "invalid or expired" in str(exc.value)


from PIL import Image
from services import keyword_tagging


@pytest.fixture
def app_and_db(tmp_path):
    """Create a test app with sample data for iNat tests."""
    import config as cfg
    from app import create_app

    cfg.CONFIG_PATH = str(tmp_path / "config.json")

    db_path = str(tmp_path / "test.db")
    thumb_dir = str(tmp_path / "thumbs")
    os.makedirs(thumb_dir)

    d = Database(db_path)
    ws_id = d.catalog_key
    d.commit()
    d.verify_catalog_key(ws_id)

    # Create a real photo file on disk so submit can read it
    photo_dir = str(tmp_path / "photos")
    os.makedirs(photo_dir)
    Image.new('RGB', (100, 100)).save(os.path.join(photo_dir, 'bird.jpg'))

    fid = workspace_folders.add_folder(d, photo_dir, name='photos')
    pid = photo_ingest.add_photo(d, folder_id=fid, filename='bird.jpg', extension='.jpg',
                      file_size=1000, file_mtime=1.0, timestamp='2024-06-01T10:00:00')

    # Add a detection and prediction for the photo
    det_ids = d.detections.save(pid, [
        {"box": {"x": 0.1, "y": 0.1, "w": 0.3, "h": 0.4}, "confidence": 0.9, "category": "animal"}
    ], detector_model="MDV6")
    d.predictions.add(det_ids[0], "Northern Cardinal", 0.95, "test-model",
                     taxonomy={"scientific_name": "Cardinalis cardinalis"})
    d.commit()
    # A custom-label prediction's binomial comes from resolving its label
    # against the catalog's taxonomy, as in a real catalog.
    d.conn.execute("INSERT INTO taxa (inat_id, name, common_name, rank) "
                   "VALUES (9083, 'Cardinalis cardinalis', 'Northern Cardinal', 'species')")
    d.conn.commit()

    for p in [pid]:
        Image.new('RGB', (100, 100)).save(os.path.join(thumb_dir, f"{p}.jpg"))

    app = create_app(db_path=db_path, thumb_cache_dir=thumb_dir)
    return app, d, pid


@pytest.fixture
def oauth_provider(monkeypatch):
    """Use the real transport code, but no network or operating system credentials."""
    import inat_oauth

    monkeypatch.delenv("VIREO_INAT_CLIENT_ID", raising=False)
    store = MagicMock()
    store.get_password.side_effect = lambda service, key: credentials.get(key)
    store.set_password.side_effect = lambda service, key, value: credentials.update({key: value})
    store.delete_password.side_effect = lambda service, key: credentials.pop(key)
    credentials = {}
    monkeypatch.setattr(inat_oauth, "_system_store", lambda: store)
    requests = []

    def respond(method, url, *, headers, data, timeout, allow_redirects):
        assert not allow_redirects and timeout
        assert url.startswith("https://www.inaturalist.org/")
        requests.append((method, url, data))
        if url.endswith("/oauth/token"):
            assert method == "POST" and "Authorization" not in headers
            payload = {"access_token": "persistent-grant"}
        elif url.endswith("/users/api_token"):
            assert method == "GET" and headers["Authorization"] == "Bearer persistent-grant"
            payload = {"api_token": f"daily-token-{len(requests)}"}
        else:
            assert url.endswith("/users/edit.json") and method == "GET"
            assert headers["Authorization"] == f"Bearer daily-token-{len(requests) - 1}"
            payload = {"login": "birder"}
        return MagicMock(status_code=200, json=lambda: payload)

    monkeypatch.setattr(inat_oauth.requests, "request", respond)
    return requests, credentials


def start_oauth(client):
    from urllib.parse import parse_qsl, urlsplit

    response = client.post("/api/inat/oauth/start", json={"client_id": "public-id"},
                           environ_overrides={"SERVER_PORT": "8765"})
    assert response.status_code == 200
    body = response.get_json()
    url = urlsplit(body["authorize_url"])
    assert url.scheme == "https" and url.netloc == "www.inaturalist.org" and url.path == "/oauth/authorize"
    return body["attempt"], dict(parse_qsl(url.query))


def connect_oauth(client):
    from inat_oauth import CALLBACK

    attempt, params = start_oauth(client)
    assert client.get(CALLBACK, query_string={"state": params["state"], "code": "one-time"}).status_code == 200
    response = client.post("/api/inat/oauth/finish", json={"attempt": attempt})
    assert response.get_json() == {"login": "birder"}
    return params


def test_oauth_sign_in_and_restart(app_and_db, oauth_provider, tmp_path):
    import base64
    import hashlib

    import config
    from inat_oauth import InatOAuth

    app, _, pid = app_and_db
    client = app.test_client()
    requests, credentials = oauth_provider
    params = connect_oauth(client)
    assert params["redirect_uri"] == "http://127.0.0.1:8765/oauth/inaturalist/callback"
    assert params["response_type"] == "code" and params["scope"] == "write"
    assert params["client_id"] == "public-id" and params["code_challenge_method"] == "S256"
    form = requests[0][2]
    digest = hashlib.sha256(form["code_verifier"].encode("ascii")).digest()
    assert base64.urlsafe_b64encode(digest).rstrip(b"=").decode("ascii") == params["code_challenge"]
    assert "client_secret" not in form and "code_verifier" not in params
    assert form["redirect_uri"] == params["redirect_uri"] and form["code"] == "one-time"
    assert form["grant_type"] == "authorization_code" and form["client_id"] == "public-id"
    assert list(credentials.values()) == ["persistent-grant"]
    status = client.get("/api/inat/oauth").get_json()
    assert status == {"login": "birder", "client_id": "public-id",
                      "redirect_uri": "http://127.0.0.1/oauth/inaturalist/callback"}
    prepare = client.get(f"/api/inat/prepare/{pid}").get_json()
    assert prepare["mode"] == "direct" and prepare["oauth_login"] == "birder"
    for value in ((tmp_path / "inat-oauth.json").read_text(), str(config.load()),
                  client.get("/api/config").get_data(as_text=True), str(prepare)):
        assert "persistent-grant" not in value and "daily-token" not in value
    restarted = InatOAuth(config.CONFIG_PATH)
    assert restarted.token(restarted.account()) == "daily-token-4"
    assert restarted.token(restarted.account()) == "daily-token-4"
    assert len(requests) == 5
    assert client.post("/api/inat/oauth/disconnect", json={}).status_code == 200
    assert not credentials
    assert restarted.account().client_id == "public-id" and not restarted.account().login
    assert client.get(f"/api/inat/prepare/{pid}").get_json()["mode"] == "quick"


def test_oauth_default_id_and_locked_keyring(app_and_db, oauth_provider, monkeypatch, tmp_path):
    from inat_oauth import CALLBACK

    monkeypatch.setenv("VIREO_INAT_CLIENT_ID", "public-id")
    client = app_and_db[0].test_client()
    assert client.get("/api/inat/oauth").get_json()["client_id"] == "public-id"
    assert client.post("/api/inat/oauth/start", json={"client_id": ""}).status_code == 400
    attempt, params = start_oauth(client)
    client.get(CALLBACK, query_string={"state": params["state"], "code": "one-time"})
    with patch("inat_oauth._system_store", side_effect=RuntimeError("private detail")):
        response = client.post("/api/inat/oauth/finish", json={"attempt": attempt})
    assert response.status_code == 503 and b"private detail" not in response.data
    assert not (tmp_path / "inat-oauth.json").exists()
    assert not client.get("/api/inat/oauth").get_json()["login"]
    assert not oauth_provider[1]


def test_oauth_abandoned_exchange_cannot_replace_new_sign_in(app_and_db, oauth_provider):
    from inat_oauth import CALLBACK

    client = app_and_db[0].test_client()
    attempt, params = start_oauth(client)
    client.get(CALLBACK, query_string={"state": params["state"], "code": "one-time"})

    def restart(grant):
        start_oauth(app_and_db[0].test_client())
        return "old-token", "old-user"

    with patch("inat_oauth._api_session", side_effect=restart):
        assert client.post("/api/inat/oauth/finish", json={"attempt": attempt}).status_code == 409
    assert not client.get("/api/inat/oauth").get_json()["login"]
    assert not oauth_provider[1]


def test_oauth_only_active_state_may_deliver_one_code(app_and_db, oauth_provider):
    from inat_oauth import CALLBACK

    app, _, _ = app_and_db
    client = app.test_client()
    old, first = start_oauth(client)
    attempt, params = start_oauth(client)
    assert client.post("/api/inat/oauth/finish", json={"attempt": old}).status_code == 409
    app.config["BROWSER_AUTH_ENABLED"] = True
    browser = app.test_client()
    for state in ("", first["state"], "invalid", "é"):
        assert browser.get(CALLBACK, query_string={"state": state, "code": "bad"}).status_code == 400
    query = {"state": params["state"], "code": "do-not-reflect"}
    response = browser.get(CALLBACK, query_string=query)
    assert response.status_code == 200 and response.cache_control.no_store
    assert "Set-Cookie" not in response.headers and b"do-not-reflect" not in response.data
    assert browser.get(CALLBACK, query_string=query).status_code == 400
    assert browser.post("/api/inat/oauth/finish", json={"attempt": attempt}).status_code in (401, 403)
    assert oauth_provider == ([], {})
    app.config["BROWSER_AUTH_ENABLED"] = False
    assert client.get("/api/inat/oauth", query_string={"attempt": attempt}).get_json() == {"ready": True}
    assert client.post("/api/inat/oauth/finish", json={"attempt": attempt}).status_code == 200
    assert client.post("/api/inat/oauth/finish", json={"attempt": attempt}).status_code == 409


def test_oauth_cancel_denial_and_timeout(app_and_db, oauth_provider, monkeypatch):
    import inat_oauth

    client = app_and_db[0].test_client()
    attempt, params = start_oauth(client)
    assert client.post("/api/inat/oauth/finish", json={"attempt": attempt, "cancel": True}).status_code == 200
    assert client.get(inat_oauth.CALLBACK, query_string={"state": params["state"], "code": "late"}).status_code == 400
    attempt, params = start_oauth(client)
    denial = {"state": params["state"], "error": "access_denied", "code": "ignored"}
    assert client.get(inat_oauth.CALLBACK, query_string=denial).status_code == 200
    assert client.post("/api/inat/oauth/finish", json={"attempt": attempt}).status_code == 400
    monkeypatch.setattr(inat_oauth, "_FLOW_LIFETIME", -1)
    attempt, params = start_oauth(client)
    assert client.get("/api/inat/oauth", query_string={"attempt": attempt}).status_code == 409
    assert client.get(inat_oauth.CALLBACK, query_string={"state": params["state"], "code": "late"}).status_code == 400
    assert oauth_provider == ([], {})


@pytest.mark.parametrize("batch", [False, True])
def test_oauth_renews_for_upload_without_replaying_writes(app_and_db, oauth_provider, monkeypatch, batch):
    import config
    import inat
    import inat_oauth

    app, _, pid = app_and_db
    config.save({"inat_token": "old-manual-token"})
    client = app.test_client()
    monkeypatch.setattr(inat_oauth, "_API_LIFETIME", -1)
    connect_oauth(client)
    sub = {"photo_id": pid, "oauth_login": "birder", "expected_login": "birder"}
    endpoint, data = ("/api/inat/submit-batch", {"submissions": [sub]}) if batch else ("/api/inat/submit", sub)
    with patch("inat.submit_observation", side_effect=inat.InatAuthError("expired")) as submit:
        response = client.post(endpoint, json=data)
        assert response.status_code == (200 if batch else 401)
        submit.assert_called_once()
        assert submit.call_args.kwargs["token"] == "daily-token-4"
    with patch("inat.submit_observation", return_value=(1, "url")) as submit:
        assert client.post(endpoint, json=data).status_code == 200
        assert submit.call_args.kwargs["token"] == "daily-token-6"
        sub["expected_login"] = "someone-else"
        assert client.post(endpoint, json=data).status_code == 403
        client.post("/api/inat/oauth/disconnect", json={})
        assert client.post(endpoint, json=data).status_code == 409
        submit.assert_called_once()


def test_oauth_revocation_and_changed_account_never_fall_back_to_manual_token(app_and_db, oauth_provider):
    import config
    import inat

    app, _, pid = app_and_db
    config.save({"inat_token": "old-manual-token"})
    client = app.test_client()
    connect_oauth(client)
    with patch("inat.submit_observation", side_effect=inat.InatAuthError("expired")) as failed:
        client.post("/api/inat/submit", json={"photo_id": pid})
        failed.assert_called_once()
    with patch("inat.submit_observation") as submit:
        with patch("inat_oauth.requests.request", return_value=MagicMock(status_code=401, text="secret")):
            response = client.post("/api/inat/submit", json={"photo_id": pid})
            assert response.status_code == 401 and "secret" not in response.get_json()["error"]
        with patch("inat_oauth._api_session", return_value=("jwt", "someone-else")):
            assert client.post("/api/inat/submit", json={"photo_id": pid}).status_code == 409
        submit.assert_not_called()


def test_api_inat_prepare_includes_submission_status(app_and_db):
    app, db, pid = app_and_db
    client = app.test_client()
    # Before submission
    resp = client.get(f'/api/inat/prepare/{pid}')
    data = resp.get_json()
    assert data['already_submitted'] is False

    # After submission
    db.inat.record_submission(pid, 999, "https://www.inaturalist.org/observations/999")
    db.commit()
    resp = client.get(f'/api/inat/prepare/{pid}')
    data = resp.get_json()
    assert data['already_submitted'] is True
    assert data['existing_observation_url'] == "https://www.inaturalist.org/observations/999"


def test_api_inat_prepare_uses_assigned_location_coords(app_and_db):
    app, db, pid = app_and_db
    kid = db.conn.execute(
        "INSERT INTO keywords (name, type, latitude, longitude) "
        "VALUES (?, 'location', ?, ?)",
        ("Paris Airbnb", 48.8566, 2.3522),
    ).lastrowid
    db.conn.execute(
        "INSERT INTO photo_keywords (photo_id, keyword_id) VALUES (?, ?)",
        (pid, kid),
    )
    db.conn.commit()

    client = app.test_client()
    resp = client.get(f'/api/inat/prepare/{pid}')
    assert resp.status_code == 200
    data = resp.get_json()

    assert data['tag_options'] == ['Paris Airbnb']
    assert data['latitude'] == 48.8566
    assert data['longitude'] == 2.3522
    assert data["upload_url"] == "https://www.inaturalist.org/observations/upload"


def test_api_inat_prepare_uses_generic_browser_upload_url(app_and_db):
    """Token-free handoff opens iNaturalist's generic browser uploader.

    Prepared metadata remains in the response for direct uploads, but it must
    not be attached as unsupported uploader query parameters.
    """
    app, _db, pid = app_and_db
    client = app.test_client()
    resp = client.get(f'/api/inat/prepare/{pid}')
    assert resp.status_code == 200
    data = resp.get_json()

    assert data["upload_url"] == "https://www.inaturalist.org/observations/upload"
    assert data["scientific_name"] == "Cardinalis cardinalis"
    assert data["timestamp"].startswith("2024-06-01")


def test_api_inat_prepare_preserves_zero_coordinates(app_and_db):
    app, db, pid = app_and_db
    kid = db.conn.execute(
        "INSERT INTO keywords (name, type, latitude, longitude) "
        "VALUES (?, 'location', ?, ?)",
        ("Equator", 0.0, 0.0),
    ).lastrowid
    db.conn.execute(
        "INSERT INTO photo_keywords (photo_id, keyword_id) VALUES (?, ?)",
        (pid, kid),
    )
    db.conn.commit()

    client = app.test_client()
    resp = client.get(f'/api/inat/prepare/{pid}')
    data = resp.get_json()

    assert data["latitude"] == 0.0
    assert data["longitude"] == 0.0
    assert data["upload_url"] == "https://www.inaturalist.org/observations/upload"


def test_api_inat_prepare_marks_quick_mode_as_not_photo_upload(app_and_db):
    app, _db, pid = app_and_db
    client = app.test_client()
    resp = client.get(f'/api/inat/prepare/{pid}')
    assert resp.status_code == 200
    data = resp.get_json()

    assert data["mode"] == "quick"
    assert data["direct_upload_enabled"] is False
    assert data["photo_upload_requires_token"] is True


def test_api_inat_prepare_marks_direct_mode_with_token(app_and_db):
    app, _db, pid = app_and_db
    import config as cfg
    cfg.save({"inat_token": "fake-token"})

    client = app.test_client()
    resp = client.get(f'/api/inat/prepare/{pid}')
    assert resp.status_code == 200
    data = resp.get_json()

    assert data["mode"] == "direct"
    assert data["direct_upload_enabled"] is True
    assert data["photo_upload_requires_token"] is False


def test_api_inat_token_validates_before_saving(app_and_db):
    app, _db, _pid = app_and_db
    import config as cfg

    with patch("inat.validate_token", return_value={"login": "birder42"}):
        resp = app.test_client().post(
            "/api/inat/token", json={"token": "valid-token"},
        )

    assert resp.status_code == 200
    assert resp.get_json() == {"ok": True, "login": "birder42"}
    assert cfg.load()["inat_token"] == "valid-token"


def test_api_inat_token_does_not_save_invalid_value(app_and_db):
    app, _db, _pid = app_and_db
    import config as cfg
    cfg.save({"inat_token": "previous-token"})

    with patch("inat.validate_token", return_value=None):
        resp = app.test_client().post(
            "/api/inat/token", json={"token": "invalid-token"},
        )

    assert resp.status_code == 401
    assert cfg.load()["inat_token"] == "previous-token"


def test_api_inat_token_only_saves_latest_overlapping_request(app_and_db):
    app, _db, _pid = app_and_db
    import config as cfg

    old_started = threading.Event()
    release_old = threading.Event()
    responses = {}

    def validate(token):
        if token == "older-token":
            old_started.set()
            assert release_old.wait(timeout=synchronization_timeout(5))
            return {"login": "older-user"}
        return {"login": "newer-user"}

    def send_old_request():
        responses["old"] = app.test_client().post(
            "/api/inat/token", json={"token": "older-token"},
        )

    with patch("inat.validate_token", side_effect=validate):
        old_thread = threading.Thread(target=send_old_request)
        old_thread.start()
        assert old_started.wait(timeout=synchronization_timeout(5))
        newer = app.test_client().post(
            "/api/inat/token", json={"token": "newer-token"},
        )
        release_old.set()
        old_thread.join(timeout=synchronization_timeout(5))

    assert not old_thread.is_alive()
    assert newer.status_code == 200
    assert responses["old"].status_code == 409
    assert cfg.load()["inat_token"] == "newer-token"


def test_api_inat_token_does_not_overwrite_settings_write(app_and_db):
    app, _db, _pid = app_and_db
    import config as cfg

    validation_started = threading.Event()
    release_validation = threading.Event()
    responses = {}

    def validate(_token):
        validation_started.set()
        assert release_validation.wait(timeout=synchronization_timeout(5))
        return {"login": "modal-user"}

    def send_modal_request():
        responses["modal"] = app.test_client().post(
            "/api/inat/token", json={"token": "modal-token"},
        )

    with patch("inat.validate_token", side_effect=validate):
        modal_thread = threading.Thread(target=send_modal_request)
        modal_thread.start()
        assert validation_started.wait(timeout=synchronization_timeout(5))
        settings = app.test_client().post(
            "/api/config", json={"inat_token": "settings-token"},
        )
        release_validation.set()
        modal_thread.join(timeout=synchronization_timeout(5))

    assert not modal_thread.is_alive()
    assert settings.status_code == 200
    assert responses["modal"].status_code == 409
    assert cfg.load()["inat_token"] == "settings-token"


def test_api_inat_token_rejects_aba_settings_writes(app_and_db):
    app, _db, _pid = app_and_db
    import config as cfg
    cfg.save({"inat_token": "original-token"})

    validation_started = threading.Event()
    release_validation = threading.Event()
    responses = {}

    def validate(_token):
        validation_started.set()
        assert release_validation.wait(timeout=synchronization_timeout(5))
        return {"login": "modal-user"}

    def send_modal_request():
        responses["modal"] = app.test_client().post(
            "/api/inat/token", json={"token": "modal-token"},
        )

    with patch("inat.validate_token", side_effect=validate):
        modal_thread = threading.Thread(target=send_modal_request)
        modal_thread.start()
        assert validation_started.wait(timeout=synchronization_timeout(5))
        first_write = app.test_client().post(
            "/api/config", json={"inat_token": "temporary-token"},
        )
        second_write = app.test_client().post(
            "/api/config", json={"inat_token": "original-token"},
        )
        release_validation.set()
        modal_thread.join(timeout=synchronization_timeout(5))

    assert not modal_thread.is_alive()
    assert first_write.status_code == 200
    assert second_write.status_code == 200
    assert responses["modal"].status_code == 409
    assert cfg.load()["inat_token"] == "original-token"


def test_api_inat_token_superseded_by_settings_patch(app_and_db):
    """A schema-settings PATCH of inat_token bumps the shared generation.

    The PATCH writes a different token and then restores the original, so
    the config file looks untouched when the modal's validation finishes.
    Only the generation counter shared between the settings and iNaturalist
    blueprints can tell the modal request it was superseded.
    """
    app, _db, _pid = app_and_db
    import config as cfg
    cfg.save({"inat_token": "original-token"})

    validation_started = threading.Event()
    release_validation = threading.Event()
    responses = {}

    def validate(_token):
        validation_started.set()
        assert release_validation.wait(timeout=synchronization_timeout(5))
        return {"login": "modal-user"}

    def send_modal_request():
        responses["modal"] = app.test_client().post(
            "/api/inat/token", json={"token": "modal-token"},
        )

    with patch("inat.validate_token", side_effect=validate):
        modal_thread = threading.Thread(target=send_modal_request)
        modal_thread.start()
        assert validation_started.wait(timeout=synchronization_timeout(5))
        client = app.test_client()
        first_write = client.patch(
            "/api/settings/global",
            json={"key": "inat_token", "value": "temporary-token"},
        )
        second_write = client.patch(
            "/api/settings/global",
            json={"key": "inat_token", "value": "original-token"},
        )
        release_validation.set()
        modal_thread.join(timeout=synchronization_timeout(5))

    assert not modal_thread.is_alive()
    assert first_write.status_code == 200
    assert second_write.status_code == 200
    assert responses["modal"].status_code == 409
    assert responses["modal"].get_json()["error"] == (
        "A newer token validation superseded this request"
    )
    assert cfg.load()["inat_token"] == "original-token"


@pytest.mark.parametrize("settings_request", [
    # The curated form's autosave carries the stored token unchanged.
    ("/api/config", {"inat_token": "original-token", "photos_per_page": 75}),
    ("/api/config", {"photos_per_page": 75}),
    # A restored backup omits secrets, which keep their on-disk value.
    ("/api/settings/import", {"json": '{"photos_per_page": 75}'}),
])
def test_settings_write_that_keeps_the_token_does_not_supersede_modal(
    app_and_db, settings_request,
):
    """Only a changed inat_token cancels an in-flight modal validation."""
    app, _db, _pid = app_and_db
    import config as cfg
    cfg.save({"inat_token": "original-token"})
    path, body = settings_request

    validation_started = threading.Event()
    release_validation = threading.Event()
    responses = {}

    def validate(_token):
        validation_started.set()
        assert release_validation.wait(timeout=synchronization_timeout(5))
        return {"login": "modal-user"}

    def send_modal_request():
        responses["modal"] = app.test_client().post(
            "/api/inat/token", json={"token": "modal-token"},
        )

    with patch("inat.validate_token", side_effect=validate):
        modal_thread = threading.Thread(target=send_modal_request)
        modal_thread.start()
        assert validation_started.wait(timeout=synchronization_timeout(5))
        settings = app.test_client().post(path, json=body)
        release_validation.set()
        modal_thread.join(timeout=synchronization_timeout(5))

    assert not modal_thread.is_alive()
    assert settings.status_code == 200, settings.get_json()
    assert responses["modal"].status_code == 200
    assert cfg.load()["inat_token"] == "modal-token"


def test_api_inat_export_uses_only_checked_metadata(app_and_db, tmp_path):
    app, db, pid = app_and_db
    destination = str(tmp_path / "exports")
    kid = db.conn.execute(
        "INSERT INTO keywords (name, type, latitude, longitude) "
        "VALUES (?, 'location', ?, ?)",
        ("Backyard", 38.9, -77.0),
    ).lastrowid
    db.conn.execute(
        "INSERT INTO photo_keywords (photo_id, keyword_id) VALUES (?, ?)",
        (pid, kid),
    )
    db.conn.commit()
    expected_path = os.path.join(destination, "bird-iNaturalist.jpg")

    with patch(
        "inat_export.export_inat_photo", return_value=expected_path,
    ) as export_photo:
        resp = app.test_client().post("/api/inat/export", json={
            "destination": destination,
            "submissions": [{
                "photo_id": pid,
                "tags": ["Perched"],
                "taxon_name": "Corvus corax",
                "observed_on": "2024-06-01",
                "include_taxon": True,
                "include_date": True,
                "include_location": False,
                "include_description": True,
                "description": "At the feeder",
            }],
            "reveal": False,
        })
        from wait import wait_for_job_via_client
        job = wait_for_job_via_client(
            app.test_client(), resp.get_json()["job_id"],
        )

    assert resp.status_code == 200
    assert job["status"] == "completed"
    data = job["result"]
    assert data["exported"][0]["filename"] == "bird-iNaturalist.jpg"
    metadata = export_photo.call_args.args[4]
    assert metadata == {
        "tags": ["Perched"],
        "taxon_name": "Corvus corax",
        "timestamp": "2024-06-01",
        "description": "At the feeder",
    }


def test_api_inat_export_marks_wholly_unsuccessful_job_failed(
    app_and_db, tmp_path,
):
    app, _db, pid = app_and_db
    from inat_export import InatExportError
    from wait import wait_for_job_via_client

    with patch(
        "inat_export.export_inat_photo",
        side_effect=InatExportError("render failed"),
    ):
        response = app.test_client().post("/api/inat/export", json={
            "destination": str(tmp_path),
            "submissions": [{"photo_id": pid}],
        })
        job = wait_for_job_via_client(
            app.test_client(), response.get_json()["job_id"],
        )

    assert response.status_code == 200
    assert job["status"] == "failed"
    assert job["errors"] == ["bird.jpg: render failed (photo 1)"]
    assert job["result"]["ok"] is False
    assert job["result"]["exported"] == []
    assert job["result"]["errors"] == [{
        "photo_id": pid,
        "filename": "bird.jpg",
        "error": "render failed",
    }]


def test_api_inat_export_partial_failure_fails_job_and_keeps_counts(
    app_and_db, tmp_path,
):
    """Exporting some photos but not others failed the export. The verdict
    was "ok if anything exported", so 1 of 2 read as "completed". Each
    failure is listed by name, not as a raw dict, and the result keeps its
    dict-shaped errors and the exported list for the modal."""
    app, db, pid = app_and_db
    from inat_export import InatExportError
    from wait import wait_for_job_via_client

    fid = db.photos.get(pid)["folder_id"]
    other = photo_ingest.add_photo(db, folder_id=fid, filename="heron.jpg", extension=".jpg",
                         file_size=1000, file_mtime=2.0)
    destination = str(tmp_path / "exports")

    def export_one(_db, _vireo_dir, photo_id, dest, _metadata, **_kw):
        if photo_id == other:
            raise InatExportError("render failed")
        return os.path.join(dest, "bird-iNaturalist.jpg")

    with patch("inat_export.export_inat_photo", side_effect=export_one):
        response = app.test_client().post("/api/inat/export", json={
            "destination": destination,
            "submissions": [{"photo_id": pid}, {"photo_id": other}],
        })
        job = wait_for_job_via_client(
            app.test_client(), response.get_json()["job_id"],
        )

    assert response.status_code == 200
    assert job["status"] == "failed"
    assert job["errors"] == ["heron.jpg: render failed (photo 2)"]
    result = job["result"]
    assert result["ok"] is False
    assert [item["photo_id"] for item in result["exported"]] == [pid]
    assert result["errors"] == [{
        "photo_id": other, "filename": "heron.jpg", "error": "render failed",
    }]
    assert job["summary"] == "1 photo exported for iNaturalist, 1 error"


@pytest.mark.parametrize("photo_id", [True, 1.9])
def test_api_inat_export_rejects_non_integer_numeric_photo_ids(
    app_and_db, tmp_path, photo_id,
):
    app, _db, _pid = app_and_db

    response = app.test_client().post("/api/inat/export", json={
        "destination": str(tmp_path),
        "submissions": [{"photo_id": photo_id}],
    })

    assert response.status_code == 400
    assert response.get_json()["error"] == "photo_id must be an integer"


def test_api_inat_export_includes_zero_coordinates(app_and_db, tmp_path):
    app, db, pid = app_and_db
    db.conn.execute(
        "UPDATE photos SET latitude = 12.0, longitude = 34.0 WHERE id = ?",
        (pid,),
    )
    db.conn.commit()

    with patch(
        "inat_export.export_inat_photo",
        return_value=str(tmp_path / "bird-iNaturalist.jpg"),
    ) as export_photo:
        resp = app.test_client().post("/api/inat/export", json={
            "destination": str(tmp_path),
            "submissions": [{
                "photo_id": pid,
                "latitude": 0.0,
                "longitude": 0.0,
                "positional_accuracy": 25,
                "include_location": True,
            }],
        })
        from wait import wait_for_job_via_client
        job = wait_for_job_via_client(
            app.test_client(), resp.get_json()["job_id"],
        )

    assert resp.status_code == 200
    assert job["status"] == "completed"
    metadata = export_photo.call_args.args[4]
    assert metadata["latitude"] == 0.0
    assert metadata["longitude"] == 0.0
    assert metadata["positional_accuracy"] == 25


@pytest.mark.parametrize(
    ("latitude", "longitude"),
    [([], 1), (1, {}), ("nan", 1), (1, "inf"), (None, 1), (True, 1)],
)
def test_api_inat_export_rejects_invalid_coordinate_snapshots(
    app_and_db, tmp_path, latitude, longitude,
):
    app, _db, pid = app_and_db

    response = app.test_client().post("/api/inat/export", json={
        "destination": str(tmp_path),
        "submissions": [{
            "photo_id": pid,
            "latitude": latitude,
            "longitude": longitude,
            "include_location": True,
        }],
    })

    assert response.status_code == 400
    assert response.get_json()["error"] == (
        "latitude and longitude must be finite numbers"
    )


@pytest.mark.parametrize(
    ("latitude", "longitude"),
    [(90.01, 1), (-90.01, 1), (1, 180.01), (1, -180.01)],
)
def test_api_inat_export_rejects_out_of_range_coordinate_snapshots(
    app_and_db, tmp_path, latitude, longitude,
):
    app, _db, pid = app_and_db

    response = app.test_client().post("/api/inat/export", json={
        "destination": str(tmp_path),
        "submissions": [{
            "photo_id": pid,
            "latitude": latitude,
            "longitude": longitude,
            "include_location": True,
        }],
    })

    assert response.status_code == 400
    assert response.get_json()["error"] == (
        "latitude or longitude is out of range"
    )


def _add_out_of_workspace_photo(db):
    base_dir = db.conn.execute("SELECT path FROM folders LIMIT 1").fetchone()["path"]
    other_dir = os.path.join(os.path.dirname(base_dir), "other-photos")
    os.makedirs(other_dir, exist_ok=True)
    Image.new('RGB', (100, 100)).save(os.path.join(other_dir, 'outside.jpg'))

    db.commit()
    fid = workspace_folders.add_folder(db, other_dir, name="other-photos", link_to_workspace=False)
    pid = photo_ingest.add_photo(
        db, folder_id=fid,
        filename='outside.jpg',
        extension='.jpg',
        file_size=1000,
        file_mtime=1.0,
        timestamp='2024-06-02T10:00:00',
    )
    return pid


def test_api_inat_prepare_rejects_unlinked_photo(app_and_db):
    app, db, _ = app_and_db
    pid = _add_out_of_workspace_photo(db)

    client = app.test_client()
    resp = client.get(f'/api/inat/prepare/{pid}')

    assert resp.status_code == 403
    assert "the library" in resp.get_json()["error"]


def test_api_inat_submit_no_token(app_and_db):
    app, db, pid = app_and_db
    client = app.test_client()
    resp = client.post('/api/inat/submit', json={'photo_id': pid})
    assert resp.status_code == 400
    assert 'token' in resp.get_json()['error'].lower()


@pytest.mark.parametrize("observation", [
    {"id": 12345, "uri": "https://www.inaturalist.org/observations/12345"},
    {"id": 12345},
    {"id": 12345, "uri": None},
    {"id": 12345, "uri": ""},
    {"id": 12345, "uri": "   "},
])
def test_api_inat_submit_success(app_and_db, observation):
    app, db, pid = app_and_db
    import config as cfg
    cfg.save({"inat_token": "fake-token"})

    client = app.test_client()
    with patch("inat.create_observation", return_value=observation), patch("inat.upload_photo"):
        resp = client.post('/api/inat/submit', json={'photo_id': pid})
    assert resp.status_code == 200
    data = resp.get_json()
    assert data['observation_id'] == 12345
    assert data['observation_url'] == "https://www.inaturalist.org/observations/12345"

    saved = db.inat.get_submissions([pid])[pid]
    assert saved["observation_id"] == data["observation_id"]
    assert saved["observation_url"] == data["observation_url"]


def test_api_inat_never_offers_a_neighbours_guessed_binomial(app_and_db):
    """Legacy burst enrichment stored another species' binomial on custom-label
    rows ("Lilac-crowned Amazon" as Amazona rhodocorytha). Neither prepare nor
    submit may hand that name to iNaturalist; the label's own resolved binomial
    goes instead, or the label itself when nothing verifies it."""
    app, db, pid = app_and_db
    import config as cfg
    cfg.save({"inat_token": "fake-token"})
    db.conn.execute("UPDATE predictions SET scientific_name = 'Cardinalis sinuatus'")
    db.conn.commit()
    client = app.test_client()
    assert client.get(f'/api/inat/prepare/{pid}').get_json()["scientific_name"] == "Cardinalis cardinalis"
    with patch("inat.submit_observation", return_value=(1, "u")) as submit:
        client.post('/api/inat/submit', json={'photo_id': pid})
    assert submit.call_args.kwargs["taxon_name"] == "Cardinalis cardinalis"

    db.conn.execute("DELETE FROM taxa")
    db.conn.commit()
    assert client.get(f'/api/inat/prepare/{pid}').get_json()["scientific_name"] == ""
    with patch("inat.submit_observation", return_value=(2, "u")) as submit:
        db.conn.execute("DELETE FROM inat_submissions")
        db.conn.commit()
        client.post('/api/inat/submit', json={'photo_id': pid})
    assert submit.call_args.kwargs["taxon_name"] == "Northern Cardinal"


@pytest.mark.parametrize("batch,include,prepared", [
    (False, False, False), (False, True, False), (True, False, False), (False, False, True), (True, False, True),
])
def test_inat_attachments_do_not_leak_source_locations(app_and_db, tmp_path, batch, include, prepared):
    """Inspect the actual multipart files locally, including an additional view.

    A publication token routes the primary photo through the prepared renderer,
    which must strip the source's metadata just like the plain copy.
    """
    import io

    import config as cfg
    import publication

    app, db, pid = app_and_db
    cfg.save({"inat_token": "fake"})
    folder = tmp_path / "photos"
    other = photo_ingest.add_photo(db, folder_id=db.photos.get(pid)["folder_id"], filename="other.jpg",
                                   extension=".jpg", file_size=1000, file_mtime=1.0)
    db.commit()
    originals = {}
    for name in ("bird.jpg", "other.jpg"):
        image = Image.new("RGB", (60, 40), "green")
        exif = Image.Exif()
        exif[274] = 6
        exif[34853] = {1: "N", 2: (32, 20, 5), 3: "W", 4: (117, 10, 1)}
        image.save(folder / name, exif=exif, comment=b"secret location", xmp=b"GPSLatitude secret location")
        with Image.open(folder / name) as source:
            assert 34853 in source.getexif()
        originals[name] = (folder / name).read_bytes()

    paths, files, observations = [], [], []

    def capture(url, **kwargs):
        response = MagicMock(status_code=200)
        response.json.return_value = {"id": 12345}
        if "files" in kwargs:
            attachment = kwargs["files"]["file"]
            paths.append(attachment.name)
            files.append(attachment.read())
        else:
            observations.append(kwargs["json"]["observation"])
        return response

    data = {"photo_id": pid, "latitude": 0 if include else None, "longitude": 12 if include else None}
    if not batch:
        data["additional_photo_ids"] = [other]
    if prepared:
        data["publication_token"] = publication._PREVIEWS.dumps(
            {"revision": publication._revision(db, pid), "override": None})
    with patch("inat.requests.post", side_effect=capture):
        client = app.test_client()
        result = (client.post("/api/inat/submit-batch", json={"submissions": [data]})
                  if batch else client.post("/api/inat/submit", json=data))
    assert result.status_code == 200
    assert len(files) == (1 if batch else 2)
    assert len(observations) == 1
    for field in ("latitude", "longitude"):
        if include:
            assert observations[0][field] == data[field]
        else:
            assert field not in observations[0]
    for blob in files:
        assert b"secret location" not in blob
        with Image.open(io.BytesIO(blob)) as image:
            assert not image.getexif()
            assert image.size == (40, 60)
    assert all(not os.path.exists(path) for path in paths)
    assert all((folder / name).read_bytes() == original for name, original in originals.items())


def test_inat_unreadable_attachment_stops_before_upload(app_and_db, tmp_path):
    import config as cfg

    app, _, pid = app_and_db
    cfg.save({"inat_token": "fake"})
    (tmp_path / "photos" / "bird.jpg").write_bytes(b"invalid photo")
    with patch("inat.requests.post") as post:
        result = app.test_client().post("/api/inat/submit", json={"photo_id": pid})
    assert result.status_code >= 400
    post.assert_not_called()


@pytest.mark.parametrize("batch", [False, True])
@pytest.mark.parametrize("tags", [None, [], ["Perched", "San Diego, CA"]])
def test_observation_sends_only_explicit_tags(app_and_db, batch, tags):
    import config as cfg

    app, db, pid = app_and_db
    cfg.save({"inat_token": "fake-token"})
    keyword_tagging.tag_photo(db, pid, db.keywords.add("Nest site"))
    db.commit()
    client = app.test_client()
    assert client.get(f"/api/inat/prepare/{pid}").get_json()["tag_options"] == ["Nest site"]
    item = {"photo_id": pid}
    if tags is not None:
        item["tags"] = tags
    response = MagicMock(status_code=201)
    response.json.return_value = {"id": 42}
    with patch("inat.requests.post", return_value=response) as post:
        result = (client.post("/api/inat/submit-batch", json={"submissions": [item]})
                  if batch else client.post("/api/inat/submit", json=item))
    assert result.status_code == 200
    observation = post.call_args_list[0].kwargs["json"]["observation"]
    if tags:
        assert observation["tag_list"] == 'Perched, "San Diego, CA"'
    else:
        assert "tag_list" not in observation
    assert client.get(f"/api/inat/prepare/{pid}").get_json()["tag_options"] == ["Nest site"]


@pytest.mark.parametrize("tags", ["name", [None], ["  "], ["a\nb"], ["x" * 257], ["x" * 250] * 3])
def test_invalid_tags_stop_before_upload_or_export(app_and_db, tmp_path, tags):
    import config as cfg

    app, _, pid = app_and_db
    cfg.save({"inat_token": "fake-token"})
    client = app.test_client()
    item = {"photo_id": pid, "tags": tags}
    with patch("inat.requests.post") as post:
        assert client.post("/api/inat/submit", json=item).status_code == 400
        result = client.post("/api/inat/submit-batch", json={"submissions": [item]})
        assert "error" in result.get_json()["results"][0]
        assert client.post("/api/inat/export", json={
            "submissions": [item], "destination": str(tmp_path),
        }).status_code == 400
        post.assert_not_called()


def test_api_inat_submit_preserves_explicit_metadata_omissions(app_and_db):
    app, _db, pid = app_and_db
    import config as cfg
    cfg.save({"inat_token": "fake-token"})

    with patch(
        "inat.submit_observation",
        return_value=(12345, "https://www.inaturalist.org/observations/12345"),
    ) as mock_submit:
        resp = app.test_client().post("/api/inat/submit", json={
            "photo_id": pid,
            "taxon_name": "",
            "observed_on": "",
            "latitude": None,
            "longitude": None,
            "description": "At the feeder",
        })

    assert resp.status_code == 200
    kwargs = mock_submit.call_args.kwargs
    assert kwargs["taxon_name"] == ""
    assert kwargs["observed_on"] == ""
    assert kwargs["latitude"] is None
    assert kwargs["longitude"] is None
    assert kwargs["description"] == "At the feeder"


@pytest.mark.parametrize("coordinate", ["latitude", "longitude"])
def test_api_inat_submit_rejects_partial_coordinates(app_and_db, coordinate):
    app, _db, pid = app_and_db
    import config as cfg
    cfg.save({"inat_token": "fake-token"})

    with patch("inat.submit_observation") as mock_submit:
        response = app.test_client().post("/api/inat/submit", json={
            "photo_id": pid,
            coordinate: 12.5,
        })

    assert response.status_code == 400
    assert response.get_json()["error"] == (
        "latitude and longitude must be provided together"
    )
    mock_submit.assert_not_called()


def test_api_inat_submit_reports_partial_upload(app_and_db):
    app, db, pid = app_and_db
    import config as cfg
    from inat import InatPartialUploadError
    cfg.save({"inat_token": "fake-token"})

    client = app.test_client()
    err = InatPartialUploadError(
        "Photo upload failed (500): boom. Observation was created without a photo.",
        observation_id=12345,
        observation_url="https://www.inaturalist.org/observations/12345",
    )
    with patch("inat.submit_observation", side_effect=err):
        resp = client.post('/api/inat/submit', json={'photo_id': pid})

    data = resp.get_json()
    assert resp.status_code == 502
    assert data["partial"] is True
    assert data["observation_id"] == 12345
    assert data["observation_url"] == "https://www.inaturalist.org/observations/12345"
    assert pid not in db.inat.get_submissions([pid])


def test_api_inat_submit_uses_edited_render(app_and_db):
    app, db, pid = app_and_db
    import config as cfg
    cfg.save({"inat_token": "fake-token"})

    folder = db.conn.execute(
        "SELECT f.path FROM photos p JOIN folders f ON f.id = p.folder_id WHERE p.id = ?",
        (pid,),
    ).fetchone()
    original_path = os.path.join(folder["path"], "bird.jpg")
    Image.new("RGB", (80, 40), (220, 30, 20)).save(original_path)
    db.set_photo_edit_recipe(pid, {"rotation": 90})
    db.commit()

    client = app.test_client()
    with patch(
        "inat.submit_observation",
        return_value=(12345, "https://www.inaturalist.org/observations/12345"),
    ) as mock_submit:
        resp = client.post("/api/inat/submit", json={"photo_id": pid})

    assert resp.status_code == 200
    upload_path = mock_submit.call_args.kwargs["photo_path"]
    assert upload_path != original_path
    assert os.path.basename(os.path.dirname(upload_path)) == "inat-uploads"
    assert os.path.isfile(upload_path)
    with Image.open(upload_path) as img:
        assert img.size == (40, 80)


def test_api_inat_submit_uses_working_copy_when_raw_source_missing(app_and_db):
    app, db, pid = app_and_db
    import config as cfg
    cfg.save({"inat_token": "fake-token"})

    vireo_dir = os.path.dirname(app.config["THUMB_CACHE_DIR"])
    working_dir = os.path.join(vireo_dir, "working")
    os.makedirs(working_dir, exist_ok=True)
    wc_rel = f"working/{pid}.jpg"
    Image.new("RGB", (80, 40), (220, 30, 20)).save(
        os.path.join(vireo_dir, wc_rel), "JPEG",
    )
    db.conn.execute(
        """UPDATE photos
           SET filename='offline.NEF', extension='.nef',
               working_copy_path=?,
               width=80, height=40
           WHERE id=?""",
        (wc_rel, pid),
    )
    db.conn.commit()
    db.set_photo_edit_recipe(pid, {"rotation": 90})
    db.commit()

    client = app.test_client()
    with patch(
        "inat.submit_observation",
        return_value=(12345, "https://www.inaturalist.org/observations/12345"),
    ) as mock_submit:
        resp = client.post("/api/inat/submit", json={"photo_id": pid})

    assert resp.status_code == 200
    upload_path = mock_submit.call_args.kwargs["photo_path"]
    assert os.path.basename(os.path.dirname(upload_path)) == "inat-uploads"
    with Image.open(upload_path) as img:
        assert img.size == (40, 80)


def test_api_inat_submit_uses_companion_when_raw_source_missing(app_and_db):
    app, db, pid = app_and_db
    import config as cfg
    cfg.save({"inat_token": "fake-token"})

    folder = db.conn.execute(
        "SELECT f.path FROM photos p JOIN folders f ON f.id = p.folder_id WHERE p.id = ?",
        (pid,),
    ).fetchone()
    companion_path = os.path.join(folder["path"], "bird.jpg")
    Image.new("RGB", (80, 40), (220, 30, 20)).save(companion_path)
    db.conn.execute(
        """UPDATE photos
           SET filename='offline.NEF', extension='.nef',
               working_copy_path=NULL,
               companion_path='bird.jpg',
               width=80, height=40
           WHERE id=?""",
        (pid,),
    )
    db.conn.commit()
    db.set_photo_edit_recipe(pid, {"rotation": 90})
    db.commit()

    client = app.test_client()
    with patch(
        "inat.submit_observation",
        return_value=(12345, "https://www.inaturalist.org/observations/12345"),
    ) as mock_submit:
        resp = client.post("/api/inat/submit", json={"photo_id": pid})

    assert resp.status_code == 200, resp.get_json()
    upload_path = mock_submit.call_args.kwargs["photo_path"]
    assert os.path.basename(os.path.dirname(upload_path)) == "inat-uploads"
    with Image.open(upload_path) as img:
        assert img.size == (40, 80)


def test_api_inat_submit_uses_companion_for_cropped_raw_source_missing(app_and_db):
    app, db, pid = app_and_db
    import config as cfg
    cfg.save({"inat_token": "fake-token"})

    folder = db.conn.execute(
        "SELECT f.path FROM photos p JOIN folders f ON f.id = p.folder_id WHERE p.id = ?",
        (pid,),
    ).fetchone()
    companion_path = os.path.join(folder["path"], "bird.jpg")
    Image.new("RGB", (80, 40), (220, 30, 20)).save(companion_path)
    db.conn.execute(
        """UPDATE photos
           SET filename='offline.NEF', extension='.nef',
               working_copy_path=NULL,
               companion_path='bird.jpg',
               width=80, height=40
           WHERE id=?""",
        (pid,),
    )
    db.conn.commit()
    db.set_photo_edit_recipe(pid, {"crop": {"x": 0, "y": 0, "w": 0.5, "h": 1}})
    db.commit()

    client = app.test_client()
    with patch(
        "inat.submit_observation",
        return_value=(12345, "https://www.inaturalist.org/observations/12345"),
    ) as mock_submit:
        resp = client.post("/api/inat/submit", json={"photo_id": pid})

    assert resp.status_code == 200, resp.get_json()
    upload_path = mock_submit.call_args.kwargs["photo_path"]
    assert os.path.basename(os.path.dirname(upload_path)) == "inat-uploads"
    with Image.open(upload_path) as img:
        assert img.size == (40, 40)


def test_inat_upload_handoff_meta_includes_math_version(app_and_db):
    """The iNat upload render reuses inat-uploads/<id>.jpg only when its
    cached metadata matches. That metadata must carry EDIT_MATH_VERSION so a
    math bump (which changes per-pixel output but not recipe/source/mtime)
    invalidates the stale render — otherwise unchanged recipes would keep
    submitting the old hard-clipped JPEG to iNaturalist after a deploy."""
    import json as _json

    from image_edits import EDIT_MATH_VERSION

    app, db, pid = app_and_db
    import config as cfg
    cfg.save({"inat_token": "fake-token"})

    folder = db.conn.execute(
        "SELECT f.path FROM photos p JOIN folders f ON f.id = p.folder_id WHERE p.id = ?",
        (pid,),
    ).fetchone()
    Image.new("RGB", (80, 40), (220, 30, 20)).save(
        os.path.join(folder["path"], "bird.jpg"),
    )
    db.set_photo_edit_recipe(pid, {"adjustments": {"exposure": 0.5}})
    db.commit()

    client = app.test_client()
    with patch(
        "inat.submit_observation",
        return_value=(12345, "https://www.inaturalist.org/observations/12345"),
    ):
        resp = client.post("/api/inat/submit", json={"photo_id": pid})
    assert resp.status_code == 200

    vireo_dir = os.path.dirname(app.config["THUMB_CACHE_DIR"])
    meta_path = os.path.join(vireo_dir, "inat-uploads", f"{pid}.json")
    assert os.path.exists(meta_path)
    with open(meta_path, encoding="utf-8") as f:
        meta = _json.load(f)
    assert meta.get("edit_math_version") == EDIT_MATH_VERSION


def test_api_inat_submit_uses_assigned_location_coords(app_and_db):
    app, db, pid = app_and_db
    import config as cfg
    cfg.save({"inat_token": "fake-token"})

    kid = db.conn.execute(
        "INSERT INTO keywords (name, type, latitude, longitude) "
        "VALUES (?, 'location', ?, ?)",
        ("Paris Airbnb", 48.8566, 2.3522),
    ).lastrowid
    db.conn.execute(
        "INSERT INTO photo_keywords (photo_id, keyword_id) VALUES (?, ?)",
        (pid, kid),
    )
    db.conn.commit()

    client = app.test_client()
    with patch("inat.submit_observation", return_value=(12345, "https://www.inaturalist.org/observations/12345")) as mock_submit:
        resp = client.post('/api/inat/submit', json={'photo_id': pid})

    assert resp.status_code == 200
    kwargs = mock_submit.call_args.kwargs
    assert kwargs["latitude"] == 48.8566
    assert kwargs["longitude"] == 2.3522


def test_api_inat_submit_rejects_unlinked_photo(app_and_db):
    app, db, _ = app_and_db
    import config as cfg
    cfg.save({"inat_token": "fake-token"})
    pid = _add_out_of_workspace_photo(db)

    client = app.test_client()
    with patch("inat.submit_observation") as mock_submit:
        resp = client.post('/api/inat/submit', json={'photo_id': pid})

    assert resp.status_code == 403
    assert "the library" in resp.get_json()["error"]
    mock_submit.assert_not_called()


def test_api_inat_submit_batch(app_and_db):
    app, db, pid = app_and_db
    import config as cfg
    cfg.save({"inat_token": "fake-token"})

    client = app.test_client()
    with patch("inat.submit_observation", return_value=(11111, "https://www.inaturalist.org/observations/11111")):
        resp = client.post('/api/inat/submit-batch', json={
            'submissions': [{'photo_id': pid}]
        })
    data = resp.get_json()
    assert len(data['results']) == 1
    assert data['results'][0]['observation_id'] == 11111


def test_api_inat_submit_batch_rejects_partial_coordinates(app_and_db):
    app, _db, pid = app_and_db
    import config as cfg
    cfg.save({"inat_token": "fake-token"})

    with patch("inat.submit_observation") as mock_submit:
        response = app.test_client().post("/api/inat/submit-batch", json={
            "submissions": [{"photo_id": pid, "latitude": 12.5}],
        })

    assert response.status_code == 200
    assert response.get_json()["results"] == [{
        "photo_id": pid,
        "error": "latitude and longitude must be provided together",
    }]
    mock_submit.assert_not_called()


def test_api_inat_submit_batch_reports_partial_upload(app_and_db):
    app, db, pid = app_and_db
    import config as cfg
    from inat import InatPartialUploadError
    cfg.save({"inat_token": "fake-token"})

    client = app.test_client()
    err = InatPartialUploadError(
        "Photo upload failed (500): boom. Observation was created without a photo.",
        observation_id=22222,
        observation_url="https://www.inaturalist.org/observations/22222",
    )
    with patch("inat.submit_observation", side_effect=err):
        resp = client.post('/api/inat/submit-batch', json={
            'submissions': [{'photo_id': pid}]
        })

    result = resp.get_json()['results'][0]
    assert result["partial"] is True
    assert result["observation_id"] == 22222
    assert result["observation_url"] == "https://www.inaturalist.org/observations/22222"


def test_api_inat_submit_batch_rejects_out_of_workspace_photo(app_and_db):
    app, db, _ = app_and_db
    import config as cfg
    cfg.save({"inat_token": "fake-token"})
    pid = _add_out_of_workspace_photo(db)

    client = app.test_client()
    with patch("inat.submit_observation") as mock_submit:
        resp = client.post('/api/inat/submit-batch', json={
            'submissions': [{'photo_id': pid}]
        })

    assert resp.status_code == 200
    data = resp.get_json()
    assert data['results'] == [{
        'photo_id': pid,
        'error': f"Photo {pid} does not belong to the library",
    }]
    mock_submit.assert_not_called()


def test_api_inat_submissions_lookup(app_and_db):
    app, db, pid = app_and_db
    db.inat.record_submission(pid, 777, "https://www.inaturalist.org/observations/777")
    db.commit()
    client = app.test_client()
    resp = client.get(f'/api/inat/submissions?photo_ids={pid}')
    data = resp.get_json()
    assert str(pid) in data or pid in data


def test_api_inat_validate_token(app_and_db):
    app, db, pid = app_and_db
    client = app.test_client()
    with patch("inat.validate_token", return_value={"login": "birder42"}):
        resp = client.post('/api/inat/validate-token', json={'token': 'fake'})
    data = resp.get_json()
    assert data['login'] == 'birder42'


def _add_second_subject(db, pid, species="Blue Jay", confidence=0.8,
                        scientific="Cyanocitta cristata", detector_confidence=0.85):
    # save() replaces the model's boxes for the photo; content-addressed ids
    # keep the fixture's cardinal box (and its prediction) as it was.
    det_ids = db.detections.save(pid, [
        {"box": {"x": 0.1, "y": 0.1, "w": 0.3, "h": 0.4}, "confidence": 0.9, "category": "animal"},
        {"box": {"x": 0.5, "y": 0.5, "w": 0.3, "h": 0.4},
         "confidence": detector_confidence, "category": "animal"},
    ], detector_model="MDV6")
    db.predictions.add(det_ids[1], species, confidence, "test-model",
                       taxonomy={"scientific_name": scientific})
    db.commit()
    return det_ids[1]


def test_api_inat_prepare_single_species_keeps_primary_and_one_option(app_and_db):
    """A one-subject photo keeps the same prefill and offers just that taxon."""
    app, _db, pid = app_and_db
    data = app.test_client().get(f'/api/inat/prepare/{pid}').get_json()
    assert data["species"] == "Northern Cardinal"
    assert data["scientific_name"] == "Cardinalis cardinalis"
    assert data["confidence"] == pytest.approx(0.95)
    assert data["species_options"] == [{
        "species": "Northern Cardinal", "scientific_name": "Cardinalis cardinalis",
        "source": "prediction", "confidence": pytest.approx(0.95), "primary": True,
        # No location pick chose this species over a higher-scored one.
        "location_pick": None,
    }]


def test_api_inat_prepare_offers_each_detections_top_species(app_and_db):
    """Two animals in one frame: both species are offered, the primary
    single-valued fields still name the most confident one."""
    app, db, pid = app_and_db
    det = _add_second_subject(db, pid)
    # A lower guess on the same detection is not a separate species.
    db.predictions.add(det, "Steller's Jay", 0.1, "test-model",
                       taxonomy={"scientific_name": "Cyanocitta stelleri"})
    db.commit()
    data = app.test_client().get(f'/api/inat/prepare/{pid}').get_json()
    assert data["species"] == "Northern Cardinal"
    assert data["scientific_name"] == "Cardinalis cardinalis"
    assert [(o["species"], o["source"], o["primary"]) for o in data["species_options"]] == [
        ("Northern Cardinal", "prediction", True),
        ("Blue Jay", "prediction", False),
    ]


def test_api_inat_prepare_lists_confirmed_species_first(app_and_db):
    """Confirmed species keywords come first; a prediction a keyword already
    names is not offered twice, and the primary marker follows it."""
    app, db, pid = app_and_db
    _add_second_subject(db, pid)
    for name in ("Northern Cardinal", "House Finch"):
        keyword_tagging.tag_photo(db, pid, db.keywords.add(name, is_species=True))
        db.commit()
    data = app.test_client().get(f'/api/inat/prepare/{pid}').get_json()
    assert data["species"] == "Northern Cardinal"
    assert [(o["species"], o["source"], o["primary"]) for o in data["species_options"]] == [
        ("House Finch", "confirmed", False),
        ("Northern Cardinal", "confirmed", True),
        ("Blue Jay", "prediction", False),
    ]
    cardinal = data["species_options"][1]
    assert cardinal["scientific_name"] == "Cardinalis cardinalis"
    assert cardinal["confidence"] is None


def test_api_inat_prepare_options_respect_detector_threshold(app_and_db):
    """A second box the workspace threshold hides does not add a species."""
    app, db, pid = app_and_db
    _add_second_subject(db, pid, detector_confidence=0.05)
    data = app.test_client().get(f'/api/inat/prepare/{pid}').get_json()
    assert [o["species"] for o in data["species_options"]] == ["Northern Cardinal"]


def test_api_inat_prepare_preserves_distinct_taxa_sharing_a_common_name(app_and_db):
    """Two detections whose top predictions share a display name but resolve
    to different taxa are both offered: dedup must not collapse homonyms."""
    app, db, pid = app_and_db
    # Two real-world homonyms: 'Red-crowned Parrot' is the preferred common
    # name of A. viridigenalis, and legacy exports also hung it on
    # A. rhodocorytha. Both taxa must stay selectable in the picker.
    db.conn.execute(
        "INSERT INTO taxa (inat_id, name, common_name, rank) "
        "VALUES (18976, 'Amazona viridigenalis', 'Red-crowned Parrot', 'species')",
    )
    db.conn.execute(
        "INSERT INTO taxa (inat_id, name, common_name, rank) "
        "VALUES (18977, 'Amazona rhodocorytha', 'Red-crowned Parrot', 'species')",
    )
    db.conn.commit()
    det_ids = db.detections.save(pid, [
        {"box": {"x": 0.1, "y": 0.1, "w": 0.3, "h": 0.4},
         "confidence": 0.9, "category": "animal"},
        {"box": {"x": 0.5, "y": 0.5, "w": 0.3, "h": 0.4},
         "confidence": 0.85, "category": "animal"},
    ], detector_model="MDV6")
    # Beat the fixture's cardinal prediction on det 0 so this homonym is the
    # detection's top prediction; different source_taxon_id on each detection
    # is what pins the two options to different identities.
    db.predictions.add(det_ids[0], "Red-crowned Parrot", 0.98, "test-model",
                       taxonomy={"scientific_name": "Amazona viridigenalis",
                                 "taxon_id": 18976})
    db.predictions.add(det_ids[1], "Red-crowned Parrot", 0.96, "test-model",
                       taxonomy={"scientific_name": "Amazona rhodocorytha",
                                 "taxon_id": 18977})
    db.commit()
    data = app.test_client().get(f'/api/inat/prepare/{pid}').get_json()
    options = data["species_options"]
    assert [o["species"] for o in options] == [
        "Red-crowned Parrot", "Red-crowned Parrot",
    ]
    assert {o["scientific_name"] for o in options} == {
        "Amazona viridigenalis", "Amazona rhodocorytha",
    }
    # Exactly one option is marked primary: the one matching the overall
    # top prediction's identity (det 0's A. viridigenalis).
    primary = [o for o in options if o["primary"]]
    assert len(primary) == 1
    assert primary[0]["scientific_name"] == "Amazona viridigenalis"


def test_account_species_includes_subspecies_ancestors_and_all_grades():
    import inat
    calls = []

    def page(path, params=None):
        if path == "users/birder":
            return {"results": [{"login": "Birder", "id": 52}]}
        calls.append(params.copy())
        taxon = {"id": 782, "ancestor_ids": [7, 781]} if params["page"] == 1 else {
            "id": 901, "ancestor_ids": [7]}
        return {"per_page": 1, "total_results": 2, "results": [{"taxon": taxon}]}

    with patch("inat._public_page", side_effect=page):
        result = inat.account_species("birder")
    assert result["login"] == "Birder"
    assert result["taxon_ids"] == [7, 781, 782, 901]
    assert [call["page"] for call in calls] == [1, 2, 1, 2]
    assert all(call["user_id"] == 52 and call["quality_grade"] == "casual,needs_id,research"
               for call in calls)


def test_account_species_incomplete_refresh_fails():
    import inat
    with patch("inat._public_page", side_effect=[
        {"results": [{"login": "birder", "id": 52}]},
        {"per_page": 500, "total_results": 10, "results": []},
    ]), pytest.raises(inat.InatApiError, match="refresh"):
        inat.account_species("birder")


def test_queue_upload_checks_token_owner_before_creating_observation(app_and_db):
    import config as cfg
    app, _, pid = app_and_db
    cfg.save({"inat_token": "fake-token"})
    with patch("inat.validate_token", return_value={"login": "other"}), patch("inat.submit_observation") as submit:
        response = app.test_client().post("/api/inat/submit", json={
            "photo_id": pid, "expected_login": "birder", "taxon_id": 781,
        })
    assert response.status_code == 403
    assert response.get_json()["code"] == "inat_token_needed"
    assert "belongs to other" in response.get_json()["error"]
    assert "for birder" in response.get_json()["error"]
    submit.assert_not_called()


def test_queue_upload_asks_for_a_new_token_when_the_saved_one_expired(app_and_db):
    import config as cfg
    app, _, pid = app_and_db
    cfg.save({"inat_token": "fake-token"})
    with patch("inat.validate_token", return_value=None), patch("inat.submit_observation") as submit:
        response = app.test_client().post("/api/inat/submit", json={
            "photo_id": pid, "expected_login": "birder", "taxon_id": 781,
        })
    assert response.status_code == 401
    body = response.get_json()
    assert body["code"] == "inat_token_needed"
    assert body["error"] == "The saved iNaturalist token has expired. Paste a new token for birder."
    submit.assert_not_called()


def test_expired_manual_token_at_upload_asks_for_a_new_token(app_and_db):
    import config as cfg
    import inat
    app, _, pid = app_and_db
    cfg.save({"inat_token": "fake-token"})
    with patch("inat.submit_observation", side_effect=inat.InatAuthError("expired")):
        response = app.test_client().post("/api/inat/submit", json={"photo_id": pid})
    assert response.status_code == 401
    assert response.get_json()["code"] == "inat_token_needed"


@pytest.mark.parametrize("new_total", [1, 3])
def test_account_species_rejects_changed_total(new_total):
    import inat
    with patch("inat._public_page", side_effect=[
        {"results": [{"login": "birder", "id": 52}]},
        {"per_page": 1, "total_results": 2, "results": [{"taxon": {"id": 8, "ancestor_ids": []}}]},
        {"per_page": 1, "total_results": new_total, "results": []},
    ]), pytest.raises(inat.InatApiError, match="changed"):
        inat.account_species("birder")


def test_account_species_accepts_empty_account():
    import inat
    with patch("inat._public_page", side_effect=[
        {"results": [{"login": "birder", "id": 52}]},
        {"per_page": 500, "total_results": 0, "results": []},
    ]):
        assert inat.account_species("birder")["taxon_ids"] == []


def test_account_species_rejects_replacement_with_unchanged_total():
    import inat

    def page(taxon_id):
        return {"per_page": 1, "total_results": 2,
                "results": [{"taxon": {"id": taxon_id, "ancestor_ids": [7]}}]}

    with patch("inat._public_page", side_effect=[
        {"results": [{"login": "birder", "id": 52}]},
        page(101), page(103),  # First pass straddles the replacement of 101.
        page(102), page(103),
    ]), pytest.raises(inat.InatApiError, match="changed"):
        inat.account_species("birder")


def _another_view(db, pid):
    photo = db.photos.get_with_folder_path(pid)
    Image.new("RGB", (10, 10)).save(os.path.join(photo["folder_path"], "side.jpg"))
    result = photo_ingest.add_photo(db, folder_id=photo["folder_id"], filename="side.jpg",
                                    extension=".jpg", file_size=100, file_mtime=1.0,
                                    timestamp="2024-06-02T10:00:00")
    db.commit()
    return result


@pytest.mark.parametrize("attach_fails", [False, True])
def test_grouped_views_share_one_observation(app_and_db, attach_fails):
    import config as cfg
    import inat

    app, db, pid = app_and_db
    cfg.save({"inat_token": "fake"})
    other = _another_view(db, pid)
    url = "https://www.inaturalist.org/observations/42"
    with patch("inat.submit_observation", return_value=(42, url)) as create, patch(
        "inat.upload_photo", side_effect=inat.InatApiError("offline") if attach_fails else None,
    ) as attach:
        response = app.test_client().post("/api/inat/submit", json={
            "photo_id": pid, "additional_photo_ids": [other],
        })
    create.assert_called_once()
    assert attach.call_args.args[:2] == ("fake", 42)
    assert response.get_json()["observation_url"] == url
    assert response.status_code == (502 if attach_fails else 200)
    recorded = db.inat.get_submissions([pid, other])
    assert set(recorded) == ({pid} if attach_fails else {pid, other})
    assert all(row["observation_id"] == 42 for row in recorded.values())


def test_trip_ranks_and_pages_only_photos_in_scope(app_and_db):
    app, db, pid = app_and_db
    other = _another_view(db, pid)
    client = app.test_client()
    for photo in (pid, other):
        client.post(f"/api/photos/{photo}/keywords", json={"name": "Northern Cardinal", "type": "taxonomy"})
    place = client.post(f"/api/photos/{other}/keywords", json={"name": "Lake", "type": "location"}).get_json()
    fid = db.photos.get_with_folder_path(other)["folder_id"]
    scope = {"trip": 1, "folder_id": fid, "location_id": place["keyword_id"], "date_from": "2024-06-02"}
    entry, = client.get("/api/life-list", query_string=scope).get_json()["species"]
    assert entry["photo_count"] == 1 and entry["best"]["id"] == other
    assert entry["best"]["location_name"] == "Lake"
    page = client.get("/api/life-list/species", query_string={**scope, "species": entry["species"]}).get_json()
    assert [p["id"] for p in page["photos"]] == [other]
    assert client.get("/api/life-list", query_string={**scope, "date_to": "2024-06-01"}).get_json()["species"] == []


def test_match_review_resolves_linked_species_and_persists_for_one_photo(app_and_db):
    app, db, pid = app_and_db
    client = app.test_client()
    client.post(f"/api/photos/{pid}/keywords", json={"name": "Red bird", "type": "taxonomy"})
    match = client.get("/api/inat/species-match?name=Northern+Cardinal").get_json()
    assert match["id"] == 9083
    response = client.post("/api/highlights/relabel", json={"photo_ids": [pid],
                           "species": match["name"], "from_species": "Red bird"})
    assert response.status_code == 200
    species, = client.get("/api/life-list").get_json()["species"]
    assert species["inat_id"] == 9083


def test_nearby_species_query_uses_selected_workspace_location(app_and_db):
    app, db, pid = app_and_db
    client = app.test_client()
    place = client.post(f"/api/photos/{pid}/keywords", json={"name": "Marsh", "type": "location"}).get_json()
    kid = place["keyword_id"]
    db.conn.execute("UPDATE keywords SET latitude=0, longitude=-2 WHERE id=?", (kid,))
    db.commit()
    calls = []

    def fetch(path, params=None):
        if path == "users/birder":
            return {"results": [{"login": "birder", "id": 42}]}
        calls.append((path, params))
        return {"total_results": 0, "per_page": 500, "results": []}

    with patch("inat._public_page", side_effect=fetch):
        res = client.get("/api/inat/account-species", query_string={"login": "birder", "location_id": kid})
    assert res.status_code == 200
    (path, params), = calls
    assert path == "observations/species_counts"
    assert (params["lat"], params["lng"], params["radius"], params["user_id"]) == (0, -2, 10, 42)


def test_account_species_saves_the_loaded_username_in_config(app_and_db):
    import config as cfg

    app, _db, _pid = app_and_db
    client = app.test_client()
    cfg.save({"inat_token": "keep"})

    def fetch(path, params=None):
        if path == "users/Birder":
            return {"results": [{"login": "birder", "id": 42}]}
        if path.startswith("users/"):
            return {"results": []}
        return {"total_results": 0, "per_page": 500, "results": []}

    with patch("inat._public_page", side_effect=fetch):
        assert client.get("/api/inat/account-species", query_string={"login": "nobody"}).status_code != 200
        assert "inat_login" not in cfg.read_raw_config_file()
        assert client.get("/api/inat/account-species", query_string={"login": "Birder"}).status_code == 200
    assert cfg.read_raw_config_file() == {"inat_token": "keep", "inat_login": "birder"}
    assert client.get("/api/config").get_json()["inat_login"] == "birder"


@pytest.mark.parametrize("reviewed", [False, True])
def test_multiple_views_render_an_unedited_offline_raw_as_jpeg(app_and_db, reviewed):
    import config as cfg

    app, db, primary = app_and_db
    cfg.save({"inat_token": "fake"})
    other = _another_view(db, primary)
    db.conn.execute("UPDATE photos SET filename='side.NEF', extension='.nef', companion_path='side.jpg' WHERE id=?",
                    (other,))
    db.commit()
    client = app.test_client()
    data = {"photo_id": primary, "additional_photo_ids": [other]}
    if reviewed:
        data["view_tokens"] = {str(other): client.get(f"/api/inat/prepare/{other}").json["saved_token"]}

    def inspect(_token, _oid, path):
        with Image.open(path) as image:
            assert image.format == "JPEG"

    with patch("inat.submit_observation", return_value=(42, "https://www.inaturalist.org/observations/42")), patch(
        "inat.upload_photo", side_effect=inspect,
    ) as attach:
        response = client.post("/api/inat/submit", json=data)
    assert response.status_code == 200, response.get_json()
    attach.assert_called_once()
    if reviewed:
        assert not os.path.exists(attach.call_args.args[2])


def test_grouped_upload_checks_every_view_before_creating_observation(app_and_db):
    import config as cfg

    app, db, pid = app_and_db
    cfg.save({"inat_token": "fake"})
    hidden = _add_out_of_workspace_photo(db)
    with patch("inat.submit_observation") as create:
        response = app.test_client().post("/api/inat/submit", json={"photo_id": pid, "additional_photo_ids": [hidden]})
    assert response.status_code == 404
    create.assert_not_called()


def test_trip_uses_library_snapshot_for_ranking_and_alternates(app_and_db):
    app, db, pid = app_and_db
    client = app.test_client()
    other = _another_view(db, pid)
    for photo in (pid, other):
        client.post(f"/api/photos/{photo}/keywords", json={"name": "Northern Cardinal", "type": "taxonomy"})
    db.photo_labels.set(other, "purple")
    db.commit()
    catalog = db.library.catalog()
    view = {"version": 1, "source": {"kind": "library"}, "catalog": catalog,
            "rules": [{"field": "metadata", "op": "contains", "value": "purple"}]}
    saved = client.post("/api/library/views", json={
        "action": "snapshot", "catalog": catalog, "name": "Side views", "view": view,
    }).get_json()
    db.photo_labels.remove(other)
    db.photo_labels.set(pid, "purple")
    db.commit()
    source = {"saved_id": saved["id"], "revision": saved["revision"], "catalog": catalog}
    body = {"library_source": source}
    url = "/api/life-list?trip=1"
    entry, = client.post(url, json=body).get_json()["species"]
    assert entry["photo_count"] == 1 and entry["best"]["id"] == other
    page = client.post(
        "/api/life-list/species", query_string={"trip": 1, "species": entry["species"]}, json=body,
    )
    assert [p["id"] for p in page.get_json()["photos"]] == [other]
    assert client.post(url + "&date_to=2024-06-01", json=body).get_json()["species"] == []
    live, = client.post(url, json={"library_source": {"view": view}}).get_json()["species"]
    assert live["best"]["id"] == pid and live["photo_count"] == 1
    for invalid in (None, {}, {**source, "revision": 900}, {**source, "catalog": "wrong"}):
        assert client.post(url, json={"library_source": invalid}).status_code == 400
    assert client.post(url, json={}).status_code == 400
    assert client.post("/api/life-list", json=body).status_code == 400


@pytest.mark.parametrize("notes", ["", "Blue & green – near the creek"])
def test_review_uploads_only_the_render_and_opens_unsaved_form(app_and_db, notes):
    import io
    from urllib.parse import parse_qs, urlsplit

    import config as cfg
    from metadata import find_exiftool

    if not find_exiftool():
        pytest.skip("ExifTool not installed")
    app, db, pid = app_and_db
    cfg.save({"inat_token": "test-token"})
    source = os.path.join(db.photos.get_with_folder_path(pid)["folder_path"], "bird.jpg")
    Image.new("RGB", (100, 100)).save(source, comment=b"secret location")
    with open(source, "rb") as original:
        before = original.read()

    def upload(url, *, files, headers, timeout, allow_redirects):
        assert url == "https://www.inaturalist.org/photos.json"
        assert headers["Authorization"] == "Bearer test-token"
        assert not allow_redirects and timeout
        payload = files["file"][1].read()
        assert b"secret location" not in payload
        with Image.open(io.BytesIO(payload)) as image:
            assert image.getexif()[274] == 1
            assert 34853 not in image.getexif()
            if notes:
                assert "Blue &amp; green – near the creek" in image.info["xmp"].decode()
        return MagicMock(status_code=201, json=lambda: {"id": 87})

    with patch("inat.requests.post", side_effect=upload) as post:
        response = app.test_client().post("/api/inat/review", json={
            "photo_id": pid, "taxon_name": "Finch & friends", "observed_on": "2026-01-02",
            "latitude": 0, "longitude": -45.3, "geoprivacy": "open", "description": notes,
            "positional_accuracy": 65,
        })
    assert response.status_code == 200, response.get_json()
    post.assert_called_once()
    url = urlsplit(response.get_json()["review_url"])
    assert url.netloc == "www.inaturalist.org" and url.path == "/observations/new"
    assert parse_qs(url.query) == {
        "local_photo_id": ["87"], "taxon_name": ["Finch & friends"],
        "observed_on_string": ["2026-01-02"], "latitude": ["0"], "longitude": ["-45.3"],
        "positional_accuracy": ["65"],
    }
    assert not db.inat.get_submissions([pid])
    with open(source, "rb") as original:
        assert original.read() == before


@pytest.mark.parametrize("fields", [
    {"geoprivacy": "obscured"}, {"geoprivacy": "private"}, {"geoprivacy": None},
    {"latitude": None}, {"longitude": 181}, {"additional_photo_ids": [2]},
])
def test_review_rejects_unsafe_or_unsupported_requests_before_upload(app_and_db, fields):
    app, _, pid = app_and_db
    with patch("inat.requests.post") as post:
        response = app.test_client().post("/api/inat/review", json={
            "photo_id": pid, "latitude": 30, "longitude": 0, "geoprivacy": "open", **fields,
        })
    assert response.status_code == 400
    post.assert_not_called()


def test_review_respects_omissions_and_does_not_record_failed_uploads(app_and_db):
    import config as cfg

    app, db, pid = app_and_db
    cfg.save({"inat_token": "test-token"})
    body = {"photo_id": pid, "taxon_id": 42, "taxon_name": "House Finch", "geoprivacy": "private"}
    with patch("inat_export.write_inat_metadata"), patch("inat.requests.post") as post:
        post.return_value.status_code = 200
        post.return_value.json.return_value = {"id": 123}
        response = app.test_client().post("/api/inat/review", json=body)
        assert response.get_json() == {
            "review_url": "https://www.inaturalist.org/observations/new?local_photo_id=123&taxon_id=42",
        }
        post.return_value.json.return_value = {}
        assert app.test_client().post("/api/inat/review", json=body).status_code == 502
        post.return_value.status_code = 401
        response = app.test_client().post("/api/inat/review", json=body)
        assert response.status_code == 401
        # A rejected manual token is replaced in the dialog, like /api/inat/submit.
        assert response.get_json()["code"] == "inat_token_needed"
    assert not db.inat.get_submissions([pid])


def test_review_without_a_saved_token_asks_for_one_before_upload(app_and_db):
    import config as cfg

    app, _, pid = app_and_db
    cfg.save({})
    with patch("inat.requests.post") as post:
        response = app.test_client().post("/api/inat/review", json={"photo_id": pid})
    assert response.status_code == 400
    assert response.get_json()["code"] == "inat_token_needed"
    post.assert_not_called()


def test_submit_job_keeps_successful_observation_on_item_failure(app_and_db):
    import config as cfg
    from wait import wait_for_job_via_client

    app, db, pid = app_and_db
    cfg.save({"inat_token": "fake-token"})
    client = app.test_client()
    url = "https://www.inaturalist.org/observations/11111"
    with patch("inat.submit_observation", return_value=(11111, url)) as submit:
        reply = client.post("/api/jobs/inat-submit", json={
            "submissions": [{"photo_id": pid}, {"photo_id": pid + 10000}]})
        job = wait_for_job_via_client(client, reply.json["job_id"])
    submit.assert_called_once()
    assert job["status"] == "failed", job
    assert job["result"]["submitted"] == [{"photo_id": pid, "observation_id": 11111, "partial": False}]
    assert "1 of 2 observations submitted" in job["result"]["summary"]


@pytest.mark.parametrize("batch", [False, True])
def test_observation_accuracy_tracks_the_submitted_point(app_and_db, batch):
    import config as cfg
    app, db, pid = app_and_db
    cfg.save({"inat_token": "test-token"})
    kid = db.get_or_create_text_location("Garden terrace")
    db.set_photo_location(pid, kid)
    db.commit()
    client = app.test_client()
    assert client.put(f"/api/keywords/{kid}", json={
        "latitude": 1, "longitude": 2, "accuracy_m": 60,
    }).status_code == 200
    for fields, expected in [
        ({}, 60),
        ({"latitude": 0, "longitude": 0, "positional_accuracy": 10}, 10),
        ({"latitude": 8, "longitude": 9}, None),
        ({"latitude": None, "longitude": None}, None),
    ]:
        item = {"photo_id": pid, **fields}
        with patch("inat.submit_observation", return_value=(123, "https://www.inaturalist.org/observations/123")) as submit:
            if batch:
                result = client.post("/api/inat/submit-batch", json={"submissions": [item]})
            else:
                result = client.post("/api/inat/submit", json=item)
        assert result.status_code == 200
        assert submit.call_args.kwargs["positional_accuracy"] == expected


@pytest.mark.parametrize("radius", [True, -1, "10", 1.5, 0, 20015088])
def test_invalid_radius_never_reaches_inaturalist(app_and_db, radius):
    import config as cfg
    app, _, pid = app_and_db
    cfg.save({"inat_token": "test-token"})
    with patch("inat.submit_observation") as submit:
        res = app.test_client().post("/api/inat/submit", json={
            "photo_id": pid, "latitude": 1, "longitude": 0, "positional_accuracy": radius,
        })
        assert res.status_code == 400
        submit.assert_not_called()


def _view_features(db, pid, vector, crop_hash, *, seconds=0):
    import numpy as np

    db.conn.execute("""UPDATE photos SET timestamp=?, phash_crop=?, dino_subject_embedding=?,
                    dino_embedding_variant='test', quality_score=.9, subject_size=.08, crop_complete=.95
                    WHERE id=?""", (f"2024-06-01T10:00:{seconds:02}", crop_hash,
                                     np.array(vector, dtype=np.float32).tobytes(), pid))
    db.commit()


def test_complementary_suggestions_respect_subject_scope_and_manual_splits(app_and_db, tmp_path):
    import json

    app, db, pid = app_and_db
    other = _another_view(db, pid)
    box = {"box": {"x": .1, "y": .1, "w": .44, "h": .36}, "confidence": .94, "category": "animal"}
    db.detections.save(other, [box], detector_model="MDV6")
    _view_features(db, pid, [1., 0.], "0011223344556677")
    _view_features(db, other, [.85, .5], "0011223344556677", seconds=1)
    client = app.test_client()

    def suggestions(query="", **body):
        resp = client.post("/api/inat/views" + query, json={"selected": [pid], **body})
        assert resp.status_code == 200, resp.json
        return resp.json["views"]

    assert not suggestions()
    _view_features(db, other, [.85, .5], "11335577ffaaaaaa", seconds=1)
    assert [s["photo_id"] for s in suggestions()] == [other]
    assert not suggestions(exclude=[other])
    assert not suggestions(selected=[pid, other])
    assert not suggestions("?trip=1&date_from=2024-06-02")
    with patch.object(type(db.photo_species), "get_species_for_photos",
                      return_value={pid: ["Northern Cardinal"], other: ["Blue Jay"]}):
        assert not suggestions()
    cache = tmp_path / f"pipeline_results_ws{db.catalog_key}.json"
    cache.write_text(json.dumps({"encounters": [{"photo_ids": [pid]}, {"photo_ids": [other]}]}))
    assert not suggestions()
    cache.write_text(json.dumps({"encounters": [{"photo_ids": [pid, other]}]}))
    assert suggestions()
    db.detections.save(other, [box, {**box, "box": dict(x=.7, y=.1, w=.2, h=.3)}], detector_model="MDV6")
    db.commit()
    assert not suggestions()


@pytest.mark.parametrize("mode", ["submit", "submit-batch"])
def test_exact_local_copies_follow_view_order_and_preserve_originals(app_and_db, tmp_path, mode):
    from pathlib import Path

    import config as cfg

    app, db, pid = app_and_db
    cfg.save({"inat_token": "fake"})
    other = _another_view(db, pid)
    folder = tmp_path / "published"
    folder.mkdir()
    collision = folder / "side-iNaturalist.jpg"
    collision.write_bytes(b"previous")
    uploads = []

    def submit(**args):
        uploads.append(Path(args["photo_path"]).read_bytes())
        return 42, "https://www.inaturalist.org/observations/42"

    def attach(token, oid, path):
        assert oid == 42
        uploads.append(Path(path).read_bytes())

    body = {"photo_id": pid, "additional_photo_ids": [other], "view_order": [other, pid],
            "copy_destination": str(folder)}
    client = app.test_client()
    with patch("inat.submit_observation", side_effect=submit) as create, patch("inat.upload_photo", side_effect=attach):
        response = client.post("/api/inat/" + mode, json=body if mode == "submit" else {"submissions": [body]})
    create.assert_called_once()
    assert response.status_code == 200, response.json
    result = response.json if mode == "submit" else response.json["results"][0]
    assert [copy["photo_id"] for copy in result["copies"]] == [other, pid]
    assert [Path(copy["path"]).read_bytes() for copy in result["copies"]] == uploads
    assert collision.read_bytes() == b"previous"
    assert len(uploads) == 2
    for photo_id in (pid, other):
        data = client.get(f"/api/photos/{photo_id}/exports").json
        assert len(data["exports"]) == 1
        event, = data["publications"]
        assert event["status"] == "attached"
        assert event["details"]["export_id"] == data["exports"][0]["id"]
        assert [v["photo_id"] for v in event["details"]["views"]] == [other, pid]


def test_failed_copy_or_invalid_view_selection_never_creates_observation(app_and_db, tmp_path):
    import config as cfg

    app, db, pid = app_and_db
    cfg.save({"inat_token": "fake"})
    other = _another_view(db, pid)
    client = app.test_client()
    with patch("inat.submit_observation") as create:
        for options in ({"copy_destination": str(tmp_path / "offline" / "photos")},
                        {"view_order": [pid, pid]}, {"view_order": [other]},
                        {"view_tokens": {str(other): "stale"}}):
            response = client.post("/api/inat/submit", json={
                "photo_id": pid, "additional_photo_ids": [other], **options,
            })
            assert response.status_code >= 400
            if "copy_destination" in options:
                assert response.json["before_upload"]
        create.assert_not_called()
    assert not db.photo_exports.publications(pid)


def test_review_copy_contains_the_final_notes_and_no_observation(app_and_db, tmp_path):
    from pathlib import Path

    import config as cfg
    from metadata import find_exiftool

    if not find_exiftool():
        pytest.skip("ExifTool not installed")
    app, db, pid = app_and_db
    cfg.save({"inat_token": "fake"})
    uploaded = []

    def review(token, path, **kwargs):
        uploaded.append(Path(path).read_bytes())
        return "https://www.inaturalist.org/observations/new?local_photo_id=5&latitude=123"

    with patch("inat.upload_for_review", side_effect=review):
        response = app.test_client().post("/api/inat/review", json={
            "photo_id": pid, "copy_destination": str(tmp_path / "review"), "description": "Wings open",
        })
    assert response.status_code == 200, response.json
    assert Path(response.json["copies"][0]["path"]).read_bytes() == uploaded[0]
    assert b"Wings open" in uploaded[0]
    entry, = db.photo_exports.publications(pid)
    assert entry["status"] == "review" and "local_photo_id" not in str(entry)
    assert not db.inat.get_submissions([pid])


def test_inat_preset_delivery_is_separate_from_uploaded_file(app_and_db, tmp_path):
    from pathlib import Path

    import config as cfg

    app, db, pid = app_and_db
    out = tmp_path / "copies"
    out.mkdir()
    preset = {"name": "PNG copy", "settings": {"format": "png", "destination": str(out)}}
    cfg.save({"inat_token": "fake", "export_presets": [preset]})
    client = app.test_client()
    with patch("inat.submit_observation", return_value=(42, "https://www.inaturalist.org/observations/42")) as submit:
        response = client.post("/api/inat/submit", json={"photo_id": pid, "copy_preset": preset})
    assert response.status_code == 200, response.json
    assert submit.call_args.kwargs["photo_path"].endswith(".jpg")
    path = Path(response.json["copies"][0]["path"])
    with Image.open(path) as image:
        assert image.format == "PNG"
    export, = db.photo_exports.records(pid)
    assert export["preset"] == "PNG copy"
    assert response.json["copies"][0]["id"] == export["id"]


def test_changed_extra_edit_invalidates_set_even_when_it_becomes_lead(app_and_db):
    import config as cfg

    app, db, pid = app_and_db
    cfg.save({"inat_token": "fake"})
    other = _another_view(db, pid)
    client = app.test_client()
    token = client.get(f"/api/inat/prepare/{other}").json["saved_token"]
    db.set_photo_edit_recipe(other, {"rotation": 90})
    db.commit()
    with patch("inat.submit_observation") as create:
        result = client.post("/api/inat/submit", json={
            "photo_id": pid, "additional_photo_ids": [other], "view_order": [other, pid],
            "view_tokens": {str(other): token},
        })
    assert result.status_code == 409
    create.assert_not_called()


def test_interrupted_creation_retains_copies_and_only_marks_attempted_view(app_and_db, tmp_path):
    from pathlib import Path

    import config as cfg
    import requests

    app, db, pid = app_and_db
    cfg.save({"inat_token": "fake"})
    other = _another_view(db, pid)
    with patch("inat.submit_observation", side_effect=requests.Timeout) as create:
        response = app.test_client().post("/api/inat/submit", json={
            "photo_id": pid, "additional_photo_ids": [other], "copy_destination": str(tmp_path / "out"),
        })
    assert response.status_code == 502
    assert "before_upload" not in response.json
    create.assert_called_once()
    assert all(Path(c["path"]).is_file() for c in response.json["copies"])
    assert len(response.json["copies"]) == 2
    first, = db.photo_exports.publications(pid)
    second, = db.photo_exports.publications(other)
    assert first["operation"] == second["operation"]
    assert (first["status"], second["status"]) == ("unconfirmed", "unsent")
    assert not db.inat.get_submissions([pid, other])


def test_rank_suppresses_second_similar_angle_and_keeps_distinct_view():
    import numpy as np
    from services.inat_views import _rank

    def frame(pid, vector, bits, aspect):
        return dict(id=pid, vector=np.asarray(vector), hash=bits, dino_embedding_variant="model",
                    file_hash=None, quality_score=.9, seconds=pid, aspect=aspect, subject_size=.05,
                    filename=f"{pid}.jpg")

    lead = frame(1, [1, 0, 0], 0, 1.4)
    back = frame(2, [.70, .714, 0], 0xff00ff00ff00ff00, .6)
    similar = frame(3, [.75, .66, 0], 0xf0f0f0f0f0f0f0f0, .67)
    wing = frame(4, [.76, 0, .65], 0x3333333333333333, 1.96)
    assert [s["photo_id"] for s in _rank([lead], [similar, back, wing])] == [2, 4]


def test_preset_gps_is_local_only_and_uses_same_approved_crop(app_and_db, tmp_path):
    from metadata import exiftool_available, extract_metadata

    if not exiftool_available():
        pytest.skip("ExifTool not installed")
    import config as cfg

    app, db, pid = app_and_db
    db.conn.execute("UPDATE photos SET latitude=?, longitude=? WHERE id=?", (33.86, -117.25, pid))
    db.set_photo_edit_recipe(pid, {"crop": {"x": 0, "y": 0, "w": 0.5, "h": 1}})
    db.commit()
    preset = {"name": "Main", "settings": {"destination": str(tmp_path / "out"), "metadata_fields": ["location"]}}
    (tmp_path / "out").mkdir()
    cfg.save({"inat_token": "fake", "export_presets": [preset]})

    def inspect(**kwargs):
        assert kwargs["latitude"] is None and kwargs["longitude"] is None
        with Image.open(kwargs["photo_path"]) as image:
            assert not image.getexif()
            assert image.size == (50, 100)
        return 42, "https://www.inaturalist.org/observations/42"

    client = app.test_client()
    token = client.get(f"/api/inat/prepare/{pid}").json["saved_token"]
    with patch("inat.submit_observation", side_effect=inspect):
        response = client.post("/api/inat/submit", json={
            "photo_id": pid, "copy_preset": preset, "publication_token": token, "latitude": None, "longitude": None,
        })
    assert response.status_code == 200, response.json
    path = response.json["copies"][0]["path"]
    with Image.open(path) as image:
        assert image.size == (50, 100)
    assert extract_metadata([path])[path]["Composite"]["GPSPosition"] == "33.86 -117.25"


def test_prepare_inat_batch_uses_catalog_identity_and_selected_metadata(app_and_db, tmp_path):
    import json
    from pathlib import Path

    from wait import wait_for_job_via_client

    app, db, pid = app_and_db
    client = app.test_client()
    source = tmp_path / "photos" / "bird.jpg"
    original = source.read_bytes()
    submission = {"photo_id": pid, "taxon_name": "Northern Cardinal", "include_taxon": True,
                  "include_date": True, "observed_on": "2024-06-01", "latitude": 15, "longitude": 10,
                  "include_location": False, "tags": []}
    body = {"destination": str(tmp_path / "exports"), "prepare_batch": True, "submissions": [submission]}
    with patch("inat_export.write_inat_metadata") as write:
        response = client.post("/api/inat/export", json=body)
        job = wait_for_job_via_client(client, response.get_json()["job_id"])
    assert job["status"] == "completed", job
    assert write.call_args.args[1] == {"taxon_name": "Cardinalis cardinalis", "tags": [], "timestamp": "2024-06-01"}
    result = job["result"]
    manifest = Path(result["manifest"])
    entry, = json.loads(manifest.read_text())
    assert (entry["common"], entry["scientific"], entry["taxon_id"]) == (
        "Northern Cardinal", "Cardinalis cardinalis", 9083,
    )
    assert entry["photo_id"] == pid
    assert entry["filename"] == "Cardinalis cardinalis.jpg"
    assert Path(result["destination"]) == manifest.parent / "photos"
    assert Path(result["exported"][0]["path"]) == manifest.parent / "photos" / entry["filename"]
    assert Path(result["exported"][0]["path"]).is_file()
    assert source.read_bytes() == original
    assert db.inat.get_submissions([pid]) == {}


def test_prepare_inat_batch_refuses_excluded_or_ambiguous_taxa(app_and_db, tmp_path):
    from wait import wait_for_job_via_client

    app, db, pid = app_and_db
    client = app.test_client()
    item = {"photo_id": pid, "taxon_name": "Northern Cardinal", "include_taxon": False}
    body = {"destination": str(tmp_path / "exports"), "prepare_batch": True, "submissions": [item], "reveal": True}
    assert client.post("/api/inat/export", json=body).status_code == 400
    assert not (tmp_path / "exports").exists()
    db.conn.execute("INSERT INTO taxa (inat_id, name, common_name, rank) "
                    "VALUES (222, 'Other species', 'Northern Cardinal', 'species')")
    db.conn.commit()
    assert client.get("/api/inat/species-match?name=Northern+Cardinal").status_code == 404
    assert client.get("/api/inat/species-match?name=Cardinalis+cardinalis").get_json()["id"] == 9083
    item["include_taxon"] = True
    with patch("inat_export.reveal_inat_exports") as reveal:
        response = client.post("/api/inat/export", json=body)
        job = wait_for_job_via_client(client, response.get_json()["job_id"])
    assert job["status"] == "failed"
    assert not job["result"].get("manifest")
    assert not list((tmp_path / "exports").rglob("*.jpg"))
    reveal.assert_not_called()


def test_incomplete_inat_batch_reports_missing_photo_without_offering_upload(app_and_db, tmp_path):
    from wait import wait_for_job_via_client

    app, _, pid = app_and_db
    client = app.test_client()
    item = {"photo_id": pid, "taxon_name": "Northern Cardinal", "include_taxon": True}
    body = {"destination": str(tmp_path / "exports"), "prepare_batch": True, "reveal": True,
            "submissions": [item, {**item, "photo_id": pid + 999}]}
    with patch("inat_export.reveal_inat_exports") as reveal, patch("inat_export.write_inat_metadata"):
        response = client.post("/api/inat/export", json=body)
        job = wait_for_job_via_client(client, response.get_json()["job_id"])
    assert job["status"] == "failed"
    result = job["result"]
    assert len(result["exported"]) == 1
    assert result["errors"][0]["error"] == "Photo not found"
    assert result["manifest"] is None
    assert not list((tmp_path / "exports").rglob("manifest.json"))
    reveal.assert_not_called()
