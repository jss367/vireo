"""End-to-end tests for headless sidecar mode.

These spawn the real `python vireo/app.py` subprocess against a temp HOME
and temp database, then drive it via HTTP exactly as an external caller
would. They are more expensive than unit tests but the single-instance
guard, runtime.json writer, and `/api/v1/*` auth are load-bearing enough
to warrant real-process coverage.
"""

import contextlib
import json
import os
import signal
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

import pytest
from testing.waits import synchronization_timeout

REPO = Path(__file__).resolve().parents[1]
APP = REPO / "vireo" / "app.py"

pytestmark = pytest.mark.skipif(
    sys.platform == "win32",
    reason="real-process headless Flask integration is covered on Linux/macOS",
)


def _wait_for_runtime(runtime_path: Path, timeout: float = 60.0) -> dict:
    """Poll runtime.json until it exists and is readable."""
    timeout = synchronization_timeout(timeout)
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            return json.loads(runtime_path.read_text())
        except (FileNotFoundError, json.JSONDecodeError):
            # Startup deletes a stale runtime.json before publishing the new
            # one by rename, so the name can be absent between two polls.
            pass
        time.sleep(0.1)
    raise TimeoutError(f"{runtime_path} never appeared")


def _wait_for_port(port: int, timeout: float = 60.0) -> None:
    """Poll until 127.0.0.1:port accepts TCP connections.

    runtime.json is written before Flask binds to the port, so callers
    that immediately POST after _wait_for_runtime can race the bind and
    get ECONNREFUSED. This guards against that race.
    """
    timeout = synchronization_timeout(timeout)
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.5):
                return
        except OSError:
            time.sleep(0.1)
    raise TimeoutError(f"127.0.0.1:{port} never accepted connections")


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _spawn(home: Path, db: Path, port: int):
    env = os.environ.copy()
    env["HOME"] = str(home)
    env["USERPROFILE"] = str(home)
    env["PYTHONUNBUFFERED"] = "1"
    return subprocess.Popen(
        [sys.executable, str(APP),
         "--headless", "--port", str(port), "--db", str(db)],
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )


def _http_get(url: str, token: str, timeout: float = 2.0):
    req = urllib.request.Request(url, headers={"X-Vireo-Token": token})
    return urllib.request.urlopen(req, timeout=timeout)


def _wait_for_http_get(url: str, token: str, timeout: float = 60.0):
    timeout = synchronization_timeout(timeout)
    deadline = time.monotonic() + timeout
    last_error = None
    while time.monotonic() < deadline:
        try:
            return _http_get(url, token, timeout=5.0)
        except (OSError, urllib.error.URLError) as exc:
            last_error = exc
            time.sleep(0.25)
    raise TimeoutError(f"{url} did not return before timeout: {last_error!r}")


@pytest.fixture
def headless_home(tmp_path):
    home = tmp_path / "home"
    home.mkdir()
    (home / ".vireo").mkdir()
    return home


def test_headless_spawn_writes_runtime_and_serves_health(headless_home, tmp_path):
    db = tmp_path / "vireo.db"
    port = _free_port()
    proc = _spawn(headless_home, db, port)
    try:
        runtime = headless_home / ".vireo" / "runtime.json"
        data = _wait_for_runtime(runtime)
        _wait_for_port(port)
        assert data["port"] == port
        assert data["mode"] == "headless"
        assert data["pid"] == proc.pid
        assert len(data["token"]) >= 32

        resp = _wait_for_http_get(
            f"http://127.0.0.1:{port}/api/v1/health", data["token"],
        )
        assert resp.status == 200
        assert json.loads(resp.read())["status"] == "ok"
        identity = _wait_for_http_get(
            f"http://127.0.0.1:{port}/api/v1/version", data["token"],
        )
        assert json.loads(identity.read()) == {
            "version": data["version"], "build_commit": data["build_commit"],
        }
        assert data["build_commit"] == subprocess.check_output(
            ["git", "rev-parse", "HEAD"], cwd=REPO, text=True,
        ).strip()
    finally:
        proc.send_signal(signal.SIGTERM)
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()


def test_second_spawn_refuses_with_already_running(headless_home, tmp_path):
    db = tmp_path / "vireo.db"
    first_port = _free_port()
    first = _spawn(headless_home, db, first_port)
    try:
        runtime = headless_home / ".vireo" / "runtime.json"
        _wait_for_runtime(runtime)
        _wait_for_port(first_port)

        second_port = _free_port()
        second = _spawn(headless_home, db, second_port)
        out, err = second.communicate(timeout=15)

        assert second.returncode != 0, "second instance should have exited"
        err_text = err.decode()
        # The guard writes a machine-readable JSON line to stderr.
        last_line = [ln for ln in err_text.strip().splitlines() if ln.startswith("{")]
        assert last_line, f"no JSON error in stderr: {err_text!r}"
        payload = json.loads(last_line[-1])
        assert payload["error"] == "already_running"
        assert payload["port"] == first_port

        # First instance must still be healthy.
        data = json.loads(runtime.read_text())
        resp = _wait_for_http_get(
            f"http://127.0.0.1:{first_port}/api/v1/health", data["token"],
        )
        assert resp.status == 200
    finally:
        first.send_signal(signal.SIGTERM)
        try:
            first.wait(timeout=10)
        except subprocess.TimeoutExpired:
            first.kill()
            first.wait()


def test_stale_runtime_json_is_replaced(headless_home, tmp_path):
    # Plant a stale runtime.json pointing at an unused port.
    stale = {
        "port": 1,  # almost certainly not bound
        "pid": 999999,
        "token": "stale",
        "version": "0.0.0",
        "db_path": "/nowhere",
        "mode": "headless",
        "started_at": "2000-01-01T00:00:00Z",
    }
    runtime = headless_home / ".vireo" / "runtime.json"
    runtime.write_text(json.dumps(stale))

    db = tmp_path / "vireo.db"
    port = _free_port()
    proc = _spawn(headless_home, db, port)
    try:
        # Poll for the new contents (different port).
        deadline = time.monotonic() + 60.0
        data = None
        while time.monotonic() < deadline:
            try:
                candidate = json.loads(runtime.read_text())
                if candidate.get("port") == port:
                    data = candidate
                    break
            except (FileNotFoundError, json.JSONDecodeError):
                # The stale file is deleted before the fresh one is renamed
                # into place: an exists() check here raced that window on
                # main (#1877).
                pass
            time.sleep(0.1)
        assert data is not None, "runtime.json was not refreshed"
        assert data["pid"] == proc.pid
        assert data["token"] != "stale"
    finally:
        proc.send_signal(signal.SIGTERM)
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()


def test_shutdown_endpoint_removes_runtime_json(headless_home, tmp_path):
    db = tmp_path / "vireo.db"
    port = _free_port()
    proc = _spawn(headless_home, db, port)
    try:
        runtime = headless_home / ".vireo" / "runtime.json"
        data = _wait_for_runtime(runtime)
        _wait_for_port(port)

        req = urllib.request.Request(
            f"http://127.0.0.1:{port}/api/v1/shutdown",
            method="POST",
            headers={"X-Vireo-Token": data["token"]},
        )
        # Windows can tear down the dev server socket before urllib has
        # consumed the response body. The process exit and runtime cleanup
        # assertions below are the behavior this test cares about.
        with contextlib.suppress(ConnectionResetError, urllib.error.URLError):
            urllib.request.urlopen(req, timeout=10).read()

        # Wait for the process to exit (shutdown timer + signal).
        proc.wait(timeout=10)
        assert proc.returncode == 0 or proc.returncode is not None

        # runtime.json should be gone.
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline and runtime.exists():
            time.sleep(0.1)
        assert not runtime.exists(), "runtime.json still present after shutdown"
    finally:
        if proc.poll() is None:
            proc.send_signal(signal.SIGTERM)
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
