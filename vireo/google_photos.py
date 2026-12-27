"""Google Photos desktop authorization and append-only album uploads."""

from __future__ import annotations

import base64
import hashlib
import json
import re
import secrets
import tempfile
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from urllib.parse import urlencode

import requests
from file_replace import replace_file
from os_credentials import system_store

SCOPE = "https://www.googleapis.com/auth/photoslibrary.appendonly"
READ_SCOPE = "https://www.googleapis.com/auth/photoslibrary.readonly.appcreateddata"
CALLBACK = "/"
_API = "https://photoslibrary.googleapis.com/v1/"
_TOKEN = "https://oauth2.googleapis.com/token"
_SERVICE = "Vireo Google Photos"
_RECONNECT = "Reconnect Google Photos in Settings → Integrations."
Data = dict[str, Any]


class GoogleError(ValueError):
    """A safe message for Jobs. Never include HTTP bodies or authorization URLs."""


class Unconfirmed(GoogleError):
    """Google might have committed a write before the response was lost."""


def _secret(key: str, value: Data | None = None, *, remove: bool = False) -> Data:
    try:
        from keyring.errors import KeyringError
    except ImportError as exc:
        raise GoogleError("System credential storage is unavailable.") from exc
    try:
        store = system_store()
        if remove:
            if store.get_password(_SERVICE, key):
                store.delete_password(_SERVICE, key)
        elif value:
            store.set_password(_SERVICE, key, json.dumps(value))
        else:
            return json.loads(store.get_password(_SERVICE, key) or "{}")
    except (KeyringError, RuntimeError, ImportError, OSError, ValueError) as exc:
        raise GoogleError("Unlock the system credential store and try again.") from exc
    return {}


def _request(url: str, *, token: str = "", write: bool = False, **kwargs: Any) -> Data:
    headers = kwargs.pop("headers", {})
    if token:
        headers["Authorization"] = "Bearer " + token
    try:
        response = requests.request("GET" if "userinfo" in url else "POST", url, headers=headers,
                                    timeout=(10, 90), allow_redirects=False, **kwargs)
        if url.endswith("/mediaItems:search") and response.status_code in (400, 403, 404):
            raise GoogleError("Cannot read this album. Check album access in Settings and whether the album still exists.")
        if response.status_code in (400, 401, 403):
            if url == _TOKEN:
                raise GoogleError("Google refused authorization. Check the Desktop client and reconnect.")
            if response.status_code == 401:
                raise GoogleError(_RECONNECT)
            raise GoogleError("Google refused this request. Check API access, storage and the album.")
        if response.status_code == 429:
            raise GoogleError("Google Photos is rate limiting uploads. Try again later.")
        if 200 <= response.status_code < 300:
            if url.endswith("/uploads"):
                return {"uploadToken": response.text.strip()}
            data = response.json()
            if isinstance(data, dict):
                return data
    except GoogleError:
        raise
    except (requests.RequestException, ValueError):
        pass
    if write:
        raise Unconfirmed("Google did not confirm the request. Check Google Photos before retrying.")
    raise GoogleError("Could not reach Google Photos. Check your connection and try again.")


def _required(data: Data, key: str) -> str:
    value = data.get(key)
    if not isinstance(value, str) or not value or not value.isprintable():
        raise GoogleError("Google did not return the expected account or upload details.")
    return value


@dataclass
class Attempt:
    client_id: str
    secret: str = field(repr=False)
    redirect: str
    upgrade: str = ""
    id: str = field(default_factory=lambda: secrets.token_urlsafe(24))
    state: str = field(default_factory=lambda: "google-photos-" + secrets.token_urlsafe(32))
    verifier: str = field(default_factory=lambda: secrets.token_urlsafe(64), repr=False)
    deadline: float = field(default_factory=lambda: time.monotonic() + 300)
    code: str | None = field(default=None, repr=False)

    def url(self) -> str:
        challenge = base64.urlsafe_b64encode(hashlib.sha256(self.verifier.encode()).digest()).rstrip(b"=")
        return "https://accounts.google.com/o/oauth2/v2/auth?" + urlencode({
            "client_id": self.client_id, "redirect_uri": self.redirect, "response_type": "code",
            "code_challenge": challenge.decode(), "code_challenge_method": "S256", "state": self.state,
            "scope": "openid email " + SCOPE + (" " + READ_SCOPE if self.upgrade else ""),
            "access_type": "offline", "prompt": "consent select_account",
        })


class GooglePhotos:
    """One connection per installation. Keep refresh credentials out of the catalog and job payloads."""

    def __init__(self, config_path: str) -> None:
        self.path = Path(config_path).with_name("google-photos.json")
        self.lock = threading.RLock()
        self.delivery = threading.Lock()
        self.pending: Attempt | None = None
        self.cached: tuple[str, str, float] | None = None

    def read(self) -> Data:
        with self.lock:
            try:
                data = json.loads(self.path.read_text(encoding="utf-8"))
                if isinstance(data, dict) and isinstance(data.get("albums"), dict):
                    return data
            except FileNotFoundError:
                return {"albums": {}}
            except (ValueError, OSError) as exc:
                raise GoogleError("Could not read Google Photos settings.") from exc
            raise GoogleError("Invalid Google Photos settings.")

    def save(self, data: Data) -> None:
        """Call while holding lock across read, change and replacement."""
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=self.path.parent) as directory:
            temp = Path(directory) / self.path.name
            temp.write_text(json.dumps(data), encoding="utf-8")
            replace_file(temp, self.path)

    def start(self, client: Data, port: int) -> Data:
        upgrade = ""
        if client.get("album_access") is True:
            upgrade = self.current(client.get("connection", ""))["connection"]
            client = _secret(upgrade)
        cid, secret = client.get("client_id"), client.get("client_secret")
        if (not isinstance(cid, str) or not re.fullmatch(r"[\w-]{1,220}\.apps\.googleusercontent\.com", cid)
                or not isinstance(secret, str) or not 0 < len(secret) <= 256):
            raise GoogleError("Choose the OAuth client JSON for a Desktop app.")
        attempt = Attempt(cid, secret, f"http://127.0.0.1:{port}{CALLBACK}", upgrade)
        with self.lock:
            if upgrade:
                self.current(upgrade)
            elif self.read().get("connection"):
                raise GoogleError("Disconnect the current Google account first.")
            self.pending = attempt
        return {"authorize_url": attempt.url(), "attempt": attempt.id}

    def callback(self, state: str, code: str) -> bool:
        with self.lock:
            attempt = self.pending
            if (not attempt or attempt.code is not None or time.monotonic() >= attempt.deadline
                    or not state.isascii() or not secrets.compare_digest(attempt.state, state)):
                return False
            attempt.code = code
            return True

    def finish(self, attempt_id: str, cancel: bool) -> bool:
        with self.lock:
            attempt = self.pending
            if not attempt or attempt.id != attempt_id or time.monotonic() >= attempt.deadline:
                raise GoogleError("Sign-in expired or was replaced. Connect again.")
            if cancel:
                self.pending = None
                return True
            if attempt.code is None:
                return False
            if not attempt.code:
                raise GoogleError("Google authorization was canceled or denied.")
            code, attempt.code = attempt.code, ""
        credentials = {"client_id": attempt.client_id, "client_secret": attempt.secret}
        tokens = _request(_TOKEN, data={
            **credentials, "grant_type": "authorization_code", "redirect_uri": attempt.redirect,
            "code": code, "code_verifier": attempt.verifier,
        })
        if SCOPE not in str(tokens.get("scope", "")).split():
            raise GoogleError("Google Photos upload permission is required.")
        if attempt.upgrade and READ_SCOPE not in str(tokens.get("scope", "")).split():
            raise GoogleError("Album access was not granted. You can still compare upload history.")
        access = _required(tokens, "access_token")
        user = _request("https://openidconnect.googleapis.com/v1/userinfo", token=access)
        profile = hashlib.sha256((attempt.client_id + ":" + _required(user, "sub")).encode()).hexdigest()
        email = _required(user, "email")
        connection = secrets.token_hex(24)
        with self.lock:
            if self.pending is not attempt or time.monotonic() >= attempt.deadline:
                raise GoogleError("This sign-in expired. Connect again.")
            self.pending = None
            data = self.current(attempt.upgrade) if attempt.upgrade else self.read()
            if attempt.upgrade and data["profile"] != profile:
                raise GoogleError("Choose the connected Google account to enable album access.")
            _secret(connection, {**credentials, "refresh_token": _required(tokens, "refresh_token")})
            try:
                data.update(profile=profile, email=email, connection=connection,
                            album_access=bool(attempt.upgrade), rules=data.get("rules", []) if attempt.upgrade else [])
                self.save(data)
            except OSError:
                _secret(connection, remove=True)
                raise
            self.cached = (connection, access, time.time() + int(tokens.get("expires_in", 0)) - 90)
            if attempt.upgrade:
                _secret(attempt.upgrade, remove=True)
        return True

    def disconnect(self) -> None:
        with self.lock:
            self.pending = self.cached = None
            data = self.read()
            if key := data.get("connection"):
                _secret(key, remove=True)
                self.save({"albums": data["albums"]})

    def current(self, connection: str) -> Data:
        data = self.read()
        if not connection or data.get("connection") != connection:
            raise GoogleError("Google account changed. Review the upload again.")
        return data

    def token(self, connection: str) -> str:
        self.current(connection)
        cached = self.cached
        if cached and cached[0] == connection and time.time() < cached[2]:
            return cached[1]
        credentials = _secret(connection)
        if not credentials:
            raise GoogleError(_RECONNECT)
        tokens = _request(_TOKEN, data={**credentials, "grant_type": "refresh_token"})
        access = _required(tokens, "access_token")
        with self.lock:
            self.current(connection)
            self.cached = (connection, access, time.time() + int(tokens.get("expires_in", 0)) - 90)
        return access

    def album_items(self, connection: str, album_id: str) -> set[str]:
        """Read only identifiers from a known album. Never treat a partial read as an empty album."""
        data = self.current(connection)
        if not data.get("album_access") or not album_id or album_id not in data["albums"].get(data["profile"], {}).values():
            raise GoogleError("Choose an album created by Vireo and enable album access in Settings.")
        ids: set[str] = set()
        seen: set[str] = set()
        body: Data = {"albumId": album_id, "pageSize": 100}
        while True:
            page = _request(_API + "mediaItems:search", token=self.token(connection),
                            params={"fields": "mediaItems(id),nextPageToken"}, json=body.copy())
            items = page.get("mediaItems", [])
            if (page.keys() - {"mediaItems", "nextPageToken"} or not isinstance(items, list)
                    or not all(isinstance(item, dict) for item in items)):
                raise GoogleError("Could not verify the whole album. Refresh and try again.")
            ids.update(_required(item, "id") for item in items)
            if "nextPageToken" not in page:
                self.current(connection)
                return ids
            cursor = _required(page, "nextPageToken")
            if cursor in seen:
                raise GoogleError("Google repeated an album page. Refresh and try again.")
            seen.add(cursor)
            body["pageToken"] = cursor

    def album(self, connection: str, title: str) -> str:
        if not title:
            return ""
        data = self.current(connection)
        albums = data["albums"].get(data["profile"], {})
        if title in albums:
            if not albums[title]:
                raise GoogleError("Album creation was interrupted. Check Google Photos and use a new album name.")
            return albums[title]
        token = self.token(connection)
        self._remember(connection, title, "")
        try:
            result = _request(_API + "albums", token=token, json={"album": {"title": title}}, write=True)
            if not isinstance(result.get("id"), str) or not result["id"]:
                raise Unconfirmed("Check whether Google Photos created the album.")
            album_id = result["id"]
        except Unconfirmed:
            raise
        except GoogleError:
            self._remember(connection, title, None)
            raise
        self._remember(connection, title, album_id)
        return album_id

    def _remember(self, connection: str, title: str, album_id: str | None) -> None:
        with self.lock:
            data = self.current(connection)
            albums = data["albums"].setdefault(data["profile"], {})
            if album_id is None:
                albums.pop(title, None)
            else:
                albums[title] = album_id
            self.save(data)

    def upload(self, connection: str, path: Path) -> str:
        if path.stat().st_size > 200_000_000:
            raise GoogleError("JPEG exceeds 200 MB. Choose a smaller export size.")
        with path.open("rb") as stream:
            result = _request(_API + "uploads", token=self.token(connection), data=stream, headers={
                "Content-Type": "application/octet-stream", "X-Goog-Upload-Content-Type": "image/jpeg",
                "X-Goog-Upload-Protocol": "raw",
            })
        return _required(result, "uploadToken")

    def create(self, access: str, album_id: str, upload: str, filename: str) -> str:
        body: Data = {"newMediaItems": [{"simpleMediaItem": {"uploadToken": upload, "fileName": filename}}]}
        if album_id:
            body["albumId"] = album_id
        response = _request(_API + "mediaItems:batchCreate", token=access, write=True, json=body)
        try:
            result = response["newMediaItemResults"][0]
            if result.get("status", {}).get("code", 0):
                raise GoogleError("Google Photos rejected the JPEG. Check your storage and album.")
            media_id = result["mediaItem"]["id"]
            if not isinstance(media_id, str) or not media_id:
                raise Unconfirmed("Check Google Photos before retrying this upload.")
            return media_id
        except (KeyError, IndexError, TypeError, AttributeError) as exc:
            raise Unconfirmed("Check Google Photos before retrying this upload.") from exc
