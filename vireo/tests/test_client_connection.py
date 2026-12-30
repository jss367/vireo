"""A read stops when its client hangs up; a write always finishes."""
import http.client
import json
import logging
import threading

import pytest
from flask import request
from services import search_lanes
from testing.waits import synchronization_timeout
from web import app_hooks, client_connection
from web.client_connection import client_gone_check, make_server

SLOW_SQL = (
    "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < {}) SELECT COUNT(*) FROM n"
)
ENDLESS = SLOW_SQL.format(10**12)
A_WHILE = SLOW_SQL.format(3_000_000)


@pytest.fixture
def server(app_and_db):
    app, _ = app_and_db
    app.config["BROWSER_AUTH_ENABLED"] = False
    server = make_server(app, host="127.0.0.1", port=0, threads=4)
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    yield app, server
    sockets = {}

    def stop():
        sockets.update(server._map)
        server._map.clear()

    # The loop ends once it has no sockets to watch. They close only after it
    # and the request threads end, because each of them, and this call, wakes
    # the loop by writing to one.
    server.trigger.pull_trigger(stop)
    thread.join(synchronization_timeout(10))
    assert not thread.is_alive()
    server.task_dispatcher.shutdown()
    server.asyncore.close_all(sockets)


def _replace(app, endpoint, sql):
    """Make ``endpoint`` run ``sql`` and record how it ended."""
    started, ended, outcome = threading.Event(), threading.Event(), {}

    def view(**_):
        db = app_hooks.get_request_db(app.config["DB_PATH"])
        started.set()
        try:
            outcome["rows"] = db.conn.execute(sql).fetchone()[0]
        except Exception as error:
            outcome["error"] = str(error)
            raise
        finally:
            ended.set()
        return {"rows": outcome["rows"]}

    app.view_functions[endpoint] = view
    return started, ended, outcome


def _send(server, path):
    connection = http.client.HTTPConnection("127.0.0.1", server.effective_port, timeout=synchronization_timeout(30))
    connection.request("POST", path, body=json.dumps({}), headers={"Content-Type": "application/json"})
    return connection


@pytest.mark.parametrize("path, endpoint", [
    ("/api/photos/query", "photos.api_photos_query"),
    ("/api/jobs/publish-site/preflight", "export.api_job_publish_site_preflight"),
])
def test_read_stops_when_its_client_hangs_up(server, caplog, path, endpoint):
    app, server = server
    started, ended, outcome = _replace(app, endpoint, ENDLESS)
    with caplog.at_level(logging.INFO):
        connection = _send(server, path)
        assert started.wait(synchronization_timeout(10))
        connection.close()
        assert ended.wait(synchronization_timeout(10))
        # The thread is free again: the same server answers the next request.
        app.view_functions[endpoint] = lambda: {"ok": True}
        assert _send(server, path).getresponse().status == 200
    assert outcome == {"error": "interrupted"}
    assert any(f"Stopped POST {path}" in r.getMessage() for r in caplog.records)
    assert not [r for r in caplog.records if r.levelno >= logging.WARNING]


def test_read_finishes_for_a_waiting_client(server, monkeypatch):
    app, server = server
    monkeypatch.setattr(client_connection, "CHECK_EVERY", 0)
    _replace(app, "photos.api_photos_query", A_WHILE)
    connection = _send(server, "/api/photos/query")
    for _ in range(2):  # the connection stays usable for the next request
        response = connection.getresponse()
        assert response.status == 200
        assert json.loads(response.read()) == {"rows": 3_000_000}
        connection.request("POST", "/api/photos/query", body="{}", headers={"Content-Type": "application/json"})
    connection.close()


def test_write_finishes_after_its_client_hangs_up(server, monkeypatch):
    app, server = server
    monkeypatch.setattr(client_connection, "CHECK_EVERY", 0)
    started, ended, outcome = _replace(app, "photo_review.set_flags", A_WHILE)
    connection = _send(server, "/api/batch/flag")
    assert started.wait(synchronization_timeout(10))
    connection.close()
    assert ended.wait(synchronization_timeout(30))
    assert outcome == {"rows": 3_000_000}


def test_queued_write_still_runs_after_its_client_hangs_up(server):
    """Every thread is busy when the flag arrives, and its page closes at once."""
    app, server = server
    busy, release, flagged = threading.Semaphore(0), threading.Event(), threading.Event()

    def occupy():
        busy.release()
        release.wait(synchronization_timeout(30))
        return {}

    def flag():
        assert request.get_json() == {}
        flagged.set()
        return {}

    app.view_functions["photos.api_photos_query"] = occupy
    app.view_functions["photo_review.set_flags"] = flag
    occupied = [_send(server, "/api/photos/query") for _ in range(4)]
    try:
        for _ in occupied:
            assert busy.acquire(timeout=synchronization_timeout(10))
        _send(server, "/api/batch/flag").close()
    finally:
        release.set()
    assert flagged.wait(synchronization_timeout(10))


def test_check_looks_at_the_socket_twice_a_second_and_remembers():
    now, looks, answers = [0.0], [], [False, True]

    def disconnected():
        looks.append(now[0])
        return answers.pop(0)

    gone = client_gone_check({"waitress.client_disconnected": disconnected}, lambda: now[0])
    assert not gone() and looks == []
    now[0] = 0.6
    assert not gone() and not gone() and looks == [0.6]
    now[0] = 1.2
    assert gone() and gone() and looks == [0.6, 1.2]


def test_no_check_without_a_server_that_can_tell():
    assert client_gone_check({}) is None


def test_read_only_endpoints_exist_and_cover_their_v1_names(app_and_db):
    app, _ = app_and_db
    assert set(app.view_functions) >= app_hooks.READ_ONLY_POST_ENDPOINTS
    assert "v1_api_photos_query" in app_hooks._STOPS_WITHOUT_CLIENT
    assert not [e for e in app_hooks._STOPS_WITHOUT_CLIENT if e.startswith("v1_set_")]


def test_a_newer_search_still_interrupts_when_the_client_is_connected(app_and_db, monkeypatch):
    app, _ = app_and_db
    monkeypatch.setattr(search_lanes, "PROGRESS_INSTRUCTIONS", 1)
    lanes = search_lanes.SearchLanes()
    monkeypatch.setattr(search_lanes, "SEARCH_LANES", lanes)
    lanes.claim("page:grid", 2)
    response = app.test_client().post(
        "/api/photos/query", json={"rules": []},
        headers={"X-Vireo-Search-Lane": "page:grid", "X-Vireo-Search-Seq": "1"},
        environ_overrides={"waitress.client_disconnected": lambda: False},
    )
    assert response.status_code == 409
