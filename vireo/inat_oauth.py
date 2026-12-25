"""iNaturalist desktop authorization and renewal of short-lived API tokens.

Only a public application ID, login, and credential reference live beside the
settings file. The OAuth grant stays in the OS credential store. The browser
receives neither the grant nor the API token derived from it.
"""

from __future__ import annotations

import base64
import hashlib
import json
import os
import re
import secrets
import sys
import tempfile
import threading
import time
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING
from urllib.parse import urlencode

import requests
from file_replace import replace_file
from inat import INAT_RAILS, INAT_TIMEOUT

if TYPE_CHECKING:
    from keyring.backend import KeyringBackend

CALLBACK = "/oauth/inaturalist/callback"
REGISTERED_URI = "http://127.0.0.1" + CALLBACK
_SERVICE = "Vireo iNaturalist"
_RECONNECT = "In Settings → Integrations, disconnect iNaturalist and connect again."
_API_LIFETIME = 23 * 60 * 60  # Leave an hour for rendering and uploading.
_FLOW_LIFETIME = 5 * 60


class OAuthError(Exception):
    def __init__(self, message: str, status: int = 400, *, code: str | None = None) -> None:
        super().__init__(message)
        self.status = status
        self.code = code


def _system_store() -> KeyringBackend:
    # Choose only OS-backed stores, including in a frozen desktop build where
    # package entry point discovery cannot be relied on.
    if sys.platform == "darwin":
        from keyring.backends.macOS import Keyring
    elif sys.platform == "win32":
        from keyring.backends.Windows import WinVaultKeyring as Keyring
    else:
        from keyring.backends.SecretService import Keyring
    store = Keyring()
    if store.priority <= 0:
        raise RuntimeError("Credential storage is unavailable")
    return store


def _credential(key: str, *, save: str | None = None, delete: bool = False) -> str | None:
    from keyring.errors import KeyringError

    try:
        store = _system_store()
        if save is not None:
            store.set_password(_SERVICE, key, save)
            return None
        token = store.get_password(_SERVICE, key)
        if delete and token:
            store.delete_password(_SERVICE, key)
        return token
    except (KeyringError, RuntimeError, ImportError, OSError, ValueError) as exc:
        raise OAuthError("Unlock your system credential store and try again.", 503) from exc


@dataclass(frozen=True)
class Account:
    client_id: str = ""
    login: str = ""
    key: str = ""


@dataclass
class _Attempt:
    client_id: str
    redirect: str
    id: str = field(default_factory=lambda: secrets.token_urlsafe(24))
    state: str = field(default_factory=lambda: secrets.token_urlsafe(32))
    verifier: str = field(default_factory=lambda: secrets.token_urlsafe(64), repr=False)
    deadline: float = field(default_factory=lambda: time.monotonic() + _FLOW_LIFETIME)
    code: str | None = field(default=None, repr=False)

    def url(self) -> str:
        digest = hashlib.sha256(self.verifier.encode("ascii")).digest()
        return INAT_RAILS + "/oauth/authorize?" + urlencode({
            "client_id": self.client_id, "redirect_uri": self.redirect, "response_type": "code",
            "state": self.state, "code_challenge_method": "S256",
            "code_challenge": base64.urlsafe_b64encode(digest).rstrip(b"=").decode("ascii"),
            "scope": "write",
        })


def _request(url: str, *, bearer: str = "", form: dict[str, str] | None = None) -> dict:
    """Use fixed HTTPS endpoints and keep provider error bodies out of the UI and logs."""
    headers = {"Accept": "application/json", "User-Agent": "Vireo (github.com/jss367/vireo)"}
    if bearer:
        headers["Authorization"] = "Bearer " + bearer
    try:
        response = requests.request("POST" if form else "GET", url, headers=headers,
                                    data=form, timeout=INAT_TIMEOUT, allow_redirects=False)
        if response.status_code in (400, 401, 403) or 300 <= response.status_code < 400:
            if form:
                raise OAuthError("iNaturalist refused sign-in. Check the application ID and redirect URI, then retry.")
            raise OAuthError(_RECONNECT, 401)
        if response.status_code != 200:
            raise OAuthError("iNaturalist could not complete this request. Try again later.", 502)
        data = response.json()
        if isinstance(data, dict):
            return data
    except (requests.RequestException, ValueError) as exc:
        raise OAuthError("Could not reach iNaturalist. Try again.", 502) from exc
    raise OAuthError("Unexpected response from iNaturalist.", 502)


def _token(data: dict, key: str) -> str:
    token = data.get(key)
    if not isinstance(token, str) or not token or not token.isascii() or not token.isprintable():
        raise OAuthError("iNaturalist did not return a token.", 502)
    return token


def _api_session(grant: str) -> tuple[str, str]:
    token = _token(_request(INAT_RAILS + "/users/api_token", bearer=grant), "api_token")
    login = _request(INAT_RAILS + "/users/edit.json", bearer=token).get("login")
    if not isinstance(login, str) or not login:
        raise OAuthError("iNaturalist did not identify the signed-in account.", 502)
    return token, login


class InatOAuth:
    """One pending browser sign-in and one connected account per Vireo server."""

    def __init__(self, config_path: str) -> None:
        self.path = Path(config_path).with_name("inat-oauth.json")
        self._lock = threading.Lock()
        self._refresh_lock = threading.Lock()
        self._pending: _Attempt | None = None
        self._cached: tuple[str, str, float] | None = None

    def account(self) -> Account:
        try:
            data = json.loads(self.path.read_text(encoding="utf-8"))
            if isinstance(data, dict) and all(isinstance(data.get(k), str) for k in ("client_id", "login", "key")):
                return Account(data["client_id"], data["login"], data["key"])
        except FileNotFoundError:
            return Account(os.environ.get("VIREO_INAT_CLIENT_ID", ""))
        except (OSError, ValueError) as exc:
            raise OAuthError("Could not read the iNaturalist connection settings.", 500) from exc
        raise OAuthError("Invalid iNaturalist connection settings.", 500)

    def _save(self, account: Account) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=self.path.parent) as directory:
            temp = Path(directory) / self.path.name
            temp.write_text(json.dumps(asdict(account)), encoding="utf-8")
            replace_file(temp, self.path)

    def start(self, client_id: str, port: int) -> dict[str, str]:
        if not re.fullmatch(r"[a-zA-Z0-9_-]{1,256}", client_id):
            raise OAuthError("Enter the public application ID from iNaturalist.")
        # Doorkeeper matches loopback redirects independently of the port.
        # Never build this URL from a browser-supplied Host header.
        attempt = _Attempt(client_id, f"http://127.0.0.1:{port}{CALLBACK}")
        with self._lock:
            if self.account().key:
                raise OAuthError("Disconnect the current iNaturalist account first.", 409)
            self._pending = attempt
        return {"authorize_url": attempt.url(), "attempt": attempt.id}

    def callback(self, state: str, code: str) -> bool:
        """The external browser can only deliver a code. It cannot save a credential."""
        with self._lock:
            attempt = self._pending
            if (not attempt or attempt.code is not None or time.monotonic() >= attempt.deadline
                    or not state.isascii() or not secrets.compare_digest(attempt.state, state)):
                return False
            attempt.code = code
            return True

    def _active(self, attempt_id: str) -> _Attempt:
        attempt = self._pending
        if not attempt or attempt.id != attempt_id or time.monotonic() >= attempt.deadline:
            raise OAuthError("This sign-in expired or was replaced. Connect again.", 409)
        return attempt

    def ready(self, attempt_id: str) -> bool:
        with self._lock:
            return self._active(attempt_id).code is not None

    def finish(self, attempt_id: str, *, cancel: bool = False) -> str | None:
        with self._lock:
            attempt = self._active(attempt_id)
            if cancel:
                self._pending = None
                return None
            if attempt.code is None:
                return None
            if not attempt.code:
                raise OAuthError("iNaturalist authorization was canceled or denied.")
            code, attempt.code = attempt.code, ""

        grant = _token(_request(INAT_RAILS + "/oauth/token", form={
            "grant_type": "authorization_code", "client_id": attempt.client_id,
            "redirect_uri": attempt.redirect, "code": code, "code_verifier": attempt.verifier,
        }), "access_token")
        token, login = _api_session(grant)
        account = Account(attempt.client_id, login, secrets.token_hex(24))
        with self._lock:
            if self._pending is not attempt or time.monotonic() >= attempt.deadline:
                raise OAuthError("This sign-in expired or was replaced. Connect again.", 409)
            self._pending = None
            _credential(account.key, save=grant)
            try:
                self._save(account)
            except OSError as exc:
                _credential(account.key, delete=True)
                raise OAuthError("Could not save the iNaturalist connection.", 500) from exc
            self._cached = (account.key, token, time.time() + _API_LIFETIME)
        return login

    def disconnect(self) -> None:
        with self._lock:
            self._pending = None
            self._cached = None
            account = self.account()
            if account.key:
                _credential(account.key, delete=True)
                try:
                    self._save(Account(account.client_id))
                except OSError as exc:
                    raise OAuthError("Could not clear the iNaturalist connection. Try disconnecting again.", 500) from exc

    def token(self, account: Account) -> str:
        # Wall time counts time spent asleep on laptops. The API token
        # keeps aging even when the local monotonic clock is suspended.
        # Serialize renewals, but allow disconnect while the HTTP calls run.
        with self._refresh_lock:
            with self._lock:
                if self.account() != account:
                    raise OAuthError("The iNaturalist account changed. Review the photo again.", 409)
                if self._cached and self._cached[0] == account.key and time.time() < self._cached[2]:
                    return self._cached[1]
            grant = _credential(account.key)
            if not grant:
                raise OAuthError(_RECONNECT, 401)
            token, login = _api_session(grant)
            with self._lock:
                if self.account() != account or login != account.login:
                    raise OAuthError("The iNaturalist account changed. Review the photo again.", 409)
                self._cached = (account.key, token, time.time() + _API_LIFETIME)
            return token

    def invalidate(self, token: str) -> None:
        with self._lock:
            if self._cached and self._cached[1] == token:
                self._cached = None
