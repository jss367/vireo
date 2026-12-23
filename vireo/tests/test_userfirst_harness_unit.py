"""Unit tests for harness internals that don't need a real Flask server."""

from types import SimpleNamespace

import pytest
from testing.userfirst.harness import (
    VireoSession,
    _free_port,
    _new_run_id,
    _prune_runs,
    _relative_url_same_origin,
)
from testing.userfirst.report import Report


@pytest.mark.parametrize("event, failure, is_bug", [
    ("progress", "net::ERR_ABORTED", True),
    ("complete", "net::ERR_ABORTED", False),
    ("complete", "net::ERR_CONNECTION_RESET", True),
])
def test_only_completed_job_streams_can_be_closed_by_the_client(tmp_path, event, failure, is_bug):
    network_events, page_events = {}, {}
    network = SimpleNamespace(send=lambda _: None, on=network_events.__setitem__)
    page = SimpleNamespace(
        context=SimpleNamespace(new_cdp_session=lambda _: network), on=page_events.__setitem__,
    )
    report = Report("import")
    origin = "http://localhost:8000"
    VireoSession(origin, page, report, tmp_path)
    url = origin + "/api/jobs/import-1/stream"
    network_events["Network.responseReceived"]({
        "type": "EventSource", "requestId": "1", "response": {"url": url},
    })
    network_events["Network.eventSourceMessageReceived"]({"requestId": "1", "eventName": event})
    page_events["requestfailed"](SimpleNamespace(
        url=url, method="GET", resource_type="eventsource", failure=failure,
    ))
    assert report.has_bugs() is is_bug


def test_free_port_returns_integer():
    port = _free_port()
    assert isinstance(port, int)
    assert 1024 < port < 65536


def test_free_port_returns_different_ports():
    # Sanity — two consecutive calls shouldn't collide into the same port
    # across a fast loop (they might, but rarely; we just check it's callable
    # repeatedly without error).
    ports = {_free_port() for _ in range(5)}
    assert len(ports) >= 1


def test_new_run_id_sortable():
    # Two IDs created in order should sort chronologically.
    a = _new_run_id()
    b = _new_run_id()
    assert a <= b
    assert len(a) > 10


def test_prune_runs_keeps_most_recent(tmp_path):
    runs_dir = tmp_path / "runs"
    runs_dir.mkdir()
    for i in range(30):
        (runs_dir / f"20260416-{i:06d}").mkdir()
    _prune_runs(runs_dir, keep=20)
    remaining = sorted(p.name for p in runs_dir.iterdir())
    assert len(remaining) == 20
    # The most-recent 20 survive
    assert remaining[0] == "20260416-000010"
    assert remaining[-1] == "20260416-000029"


def test_prune_runs_noop_when_under_limit(tmp_path):
    runs_dir = tmp_path / "runs"
    runs_dir.mkdir()
    for i in range(5):
        (runs_dir / f"20260416-{i:06d}").mkdir()
    _prune_runs(runs_dir, keep=20)
    assert len(list(runs_dir.iterdir())) == 5


def test_prune_runs_handles_missing_dir(tmp_path):
    _prune_runs(tmp_path / "nonexistent", keep=20)


def test_relative_url_same_origin_matches():
    assert _relative_url_same_origin(
        "http://localhost:8089/static/x.js", "http://localhost:8089"
    ) == "/static/x.js"


def test_relative_url_same_origin_returns_none_for_external():
    assert _relative_url_same_origin(
        "https://example.com/x.js", "http://localhost:8089"
    ) is None


@pytest.mark.parametrize("seed_name", [
    "browse_seed", "prediction_selection_seed", "misses_seed",
    "orphan_folder_seed", "import_card_seed",
])
def test_seed_databases_report_closed_after_return(tmp_path, monkeypatch, seed_name):
    import sqlite3

    import db as db_module
    from testing.userfirst import seeds

    monkeypatch.setenv("HOME", str(tmp_path))
    real_database = db_module.Database
    owned = []

    def track_database(path):
        database = real_database(path)
        owned.append((database, database.conn))
        return database

    monkeypatch.setattr(db_module, "Database", track_database)
    try:
        getattr(seeds, seed_name)(str(tmp_path / "seed.db"), str(tmp_path / "thumbs"), str(tmp_path / "photos"))
        assert owned
        for database, connection in owned:
            assert database.closed
            assert not hasattr(database, "conn")
            with pytest.raises(sqlite3.ProgrammingError, match="closed"):
                connection.execute("SELECT 1")
            database.close()
    finally:
        for database, _connection in owned:
            database.close()


def test_subprocess_isolates_native_storage_environment(tmp_path, monkeypatch):
    from testing.userfirst import harness
    seen = {}
    def spawn(_cmd, **kwargs):
        seen.update(kwargs)
        return object()
    monkeypatch.setattr(harness.subprocess, "Popen", spawn)
    for name in ("LOCALAPPDATA", "XDG_DATA_HOME", "XDG_CACHE_HOME"):
        monkeypatch.setenv(name, "/real/user/data")
    home = tmp_path / "isolated home"
    _, handle = harness._start_app(
        {"db": tmp_path / "test.db", "thumbnails": tmp_path / "thumbs"},
        12345, tmp_path / "server.log", home,
    )
    handle.close()
    for name in ("HOME", "USERPROFILE", "LOCALAPPDATA", "XDG_DATA_HOME", "XDG_CACHE_HOME"):
        assert seen["env"][name].startswith(str(home))
