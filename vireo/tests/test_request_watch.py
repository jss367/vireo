"""A request that hangs is logged while it hangs, not only when it ends."""
import logging
import threading

import pytest
from testing.waits import synchronization_timeout
from web import app_hooks, request_watch
from web.request_watch import RequestWatch, describe_shape


class Clock:
    now = 0.0

    def __call__(self):
        return self.now


@pytest.fixture
def watch(monkeypatch):
    clock = Clock()
    watch = RequestWatch(clock)
    monkeypatch.setattr(app_hooks, "REQUEST_WATCH", watch)
    return watch, clock


def _reports(caplog):
    return [r.getMessage() for r in caplog.records if r.name == request_watch.__name__]


def test_shape_shows_what_makes_a_query_slow_without_its_text():
    names = [f"Bird {i}" for i in range(807)]
    body = {
        "library_source": {"view": {"rules": [{"field": "species", "op": "in", "value": names}]}},
        "photos_per_species": 1, "include_pages": True, "token": "secret-token", "names": ["Private Place"],
    }
    assert describe_shape(body) == (
        "{library_source: {view: {rules: [{field: species, op: in, value: [807 items]}]}}, "
        "photos_per_species: 1, include_pages: True, token: <12 chars>, names: [<13 chars>]}"
    )


def test_hung_request_is_logged_with_its_body_and_stack(app_and_db, watch, caplog):
    app, _ = app_and_db
    requests, clock = watch
    entered, release = threading.Event(), threading.Event()

    def stuck_in_a_query():
        entered.set()
        release.wait(synchronization_timeout(30))
        return {}

    app.view_functions["photos.api_photos_query"] = stuck_in_a_query
    body = {"rules": [{"field": "species", "op": "in", "value": ["Verdin"] * 40}]}
    worker = threading.Thread(target=lambda: app.test_client().post("/api/photos/query", json=body))
    with caplog.at_level(logging.WARNING, logger=request_watch.__name__):
        worker.start()
        try:
            assert entered.wait(synchronization_timeout(10))
            requests.report()
            assert _reports(caplog) == []
            clock.now = 61
            requests.report()
            requests.report()
            [message] = _reports(caplog)
        finally:
            release.set()
            worker.join(synchronization_timeout(10))
        assert "still running after 1 min: POST /api/photos/query request_id=" in message
        assert "field: species, op: in, value: [40 items]" in message
        assert "stuck_in_a_query" in message
        clock.now = 10_000
        requests.report()
        assert len(_reports(caplog)) == 1


def test_long_request_is_reported_again_at_growing_intervals(watch, caplog):
    requests, clock = watch
    key = requests.begin("GET /api/slow", "{}", "id")
    logged = []
    with caplog.at_level(logging.WARNING, logger=request_watch.__name__):
        for clock.now in range(0, 9001, 60):
            before = len(_reports(caplog))
            requests.report()
            if len(_reports(caplog)) > before:
                logged.append(clock.now)
    requests.end(key)
    assert logged == [60, 300, 1800, 5400, 9000]


@pytest.mark.parametrize("path", ["/api/photos", "/api/no-such-route"])
def test_finished_requests_are_forgotten(app_and_db, watch, path):
    app, _ = app_and_db
    requests, _ = watch
    app.test_client().get(path)
    assert requests._next_key == 1
    assert requests._running == {}
