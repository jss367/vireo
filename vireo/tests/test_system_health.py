"""On-demand checks are separate from startup and avoid returning local paths."""

import sqlite3
from contextlib import closing

from services import system_health


def test_catalog_check_is_read_only_and_handles_uri_characters(tmp_path):
    path = tmp_path / "photos #1%.db"
    assert system_health.catalog_health(str(path)) == "unavailable"
    assert not path.exists()
    with closing(sqlite3.connect(path)) as connection:
        connection.execute("CREATE TABLE photo(id INTEGER PRIMARY KEY)")
    before = path.read_bytes()
    assert system_health.catalog_health(str(path)) == "ok"
    assert path.read_bytes() == before
    path.write_bytes(b"not a catalog")
    assert system_health.catalog_health(str(path)) == "failed"


def test_busy_and_expired_checks_do_not_report_corruption(tmp_path):
    path = tmp_path / "catalog.db"
    with closing(sqlite3.connect(path)) as connection:
        connection.execute("CREATE TABLE photo(id INTEGER PRIMARY KEY)")
        connection.executemany("INSERT INTO photo VALUES (?)", ((i,) for i in range(5000)))
        connection.commit()
    with system_health._check_lock:
        assert system_health.catalog_health(str(path)) == "busy"
    assert system_health.catalog_health(str(path), budget_seconds=0) == "timeout"
    assert system_health.catalog_health(str(path)) == "ok"


def test_disk_health_keeps_other_locations_when_one_fails(tmp_path):
    # A non-directory parent is an I/O error, unlike an uncreated cache.
    bad_parent = tmp_path / "file"
    bad_parent.touch()
    data = system_health.disk_health(
        str(tmp_path / "db"), str(tmp_path / "cache" / "thumbs"), str(bad_parent / "models"),
    )
    assert data["models"] is None
    assert data["thumbnails"]["capacity"] > 0
    assert data["catalog"]["free"] >= 0


def test_live_health_checks_and_cheap_startup_probe(app_and_db):
    app, _ = app_and_db
    client = app.test_client()
    assert client.get("/api/system/catalog-health").get_json() == {"status": "ok"}
    with system_health._check_lock:
        assert client.get("/api/health").get_json() == {"status": "ok"}
        headers = {"X-Vireo-Token": app.config["API_TOKEN"]}
        assert client.get("/api/v1/health", headers=headers).get_json()["status"] == "ok"
        assert client.get("/api/system/catalog-health").get_json() == {"status": "busy"}
    locations = client.get("/api/system/disk-health").get_json()
    assert set(locations) == {"catalog", "media", "thumbnails", "models"}
    for value in locations.values():
        assert set(value) == {"capacity", "free"}
        assert 0 <= value["free"] <= value["capacity"]
    models = client.get("/api/models/status").get_json()["available_models"]
    assert models and all("state" in model for model in models)
