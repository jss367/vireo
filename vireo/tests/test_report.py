"""Tests for the issue-reporting endpoint."""

import json
import logging
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

import pytest
from db import Database
from PIL import Image
from services import photo_ingest, workspace_folders


@pytest.fixture
def app_and_db(tmp_path, monkeypatch):
    """Create a test app with sample data and isolated config."""
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("USERPROFILE", str(tmp_path))
    import config as cfg
    from app import create_app

    cfg.CONFIG_PATH = str(tmp_path / "config.json")

    db_path = str(tmp_path / "test.db")
    thumb_dir = str(tmp_path / "thumbs")
    os.makedirs(thumb_dir)

    db = Database(db_path)
    ws_id = db.ensure_default_workspace()
    db.commit()
    db.set_active_workspace(ws_id)
    fid = workspace_folders.add_folder(db, "/photos/2024", name="2024")

    p1 = photo_ingest.add_photo(
        db, folder_id=fid, filename="bird1.jpg", extension=".jpg",
        file_size=1000, file_mtime=1.0, timestamp="2024-01-15T10:00:00",
    )
    Image.new("RGB", (100, 100)).save(os.path.join(thumb_dir, f"{p1}.jpg"))

    app = create_app(db_path=db_path, thumb_cache_dir=thumb_dir)
    app.config["TESTING"] = True
    return app, db


@pytest.fixture
def client(app_and_db):
    app, _ = app_and_db
    with app.test_client() as c:
        yield c


class TestReportIssue:
    def test_missing_description_returns_400(self, client):
        resp = client.post("/api/report-issue", json={})
        assert resp.status_code == 400
        assert "description" in resp.get_json()["error"].lower()

    def test_empty_description_returns_400(self, client):
        resp = client.post("/api/report-issue", json={"description": "  "})
        assert resp.status_code == 400

    def test_report_returns_local_download(self, client):
        resp = client.post("/api/report-issue", json={"description": "Something broke"})
        data = resp.get_json()
        assert data["status"] == "download"
        diag = data["diagnostics"]
        assert diag["description"] == "Something broke"
        assert "vireo_version" in diag
        assert "system" in diag
        assert "logs" in diag
        assert "app_state" in diag
        assert "recent_jobs" in diag
        assert "config" in diag
        assert "timestamp" in diag

    @pytest.mark.parametrize("available", [True, False])
    def test_desktop_log_in_download(self, client, monkeypatch, tmp_path, available):
        from web import system

        path = tmp_path / "Vireo.log"
        monkeypatch.setattr(system, "_desktop_log_path", lambda: path)
        if available:
            path.write_bytes(
                b"x" * 65536 + b"\n" + b"old entry\n" * 200
                + f"Startup failed at {tmp_path} for /photos/2024/bird.jpg\n".encode()
            )

        response = client.post("/api/report-issue", json={"description": "startup"})
        lines = response.get_json()["diagnostics"]["desktop_logs"]
        if available:
            assert lines == ["old entry"] * 199 + ["Startup failed at ~ for [PHOTO_PATH]/bird.jpg"]
        else:
            assert lines == []

    def test_diagnostics_system_fields(self, client):
        resp = client.post("/api/report-issue", json={"description": "check system"})
        system = resp.get_json()["diagnostics"]["system"]
        assert "platform" in system
        assert "python" in system
        assert "architecture" in system

    def test_sensitive_config_values_are_redacted(self, client):
        """Tokens and keys must not leak in reports."""
        import config as cfg

        current = cfg.load()
        current["hf_token"] = "hf_abc123secret"
        current["inat_token"] = "my-inat-token"
        cfg.save(current)

        resp = client.post("/api/report-issue", json={"description": "test redaction"})
        data = resp.get_json()
        config_in_report = data["diagnostics"]["config"]
        assert config_in_report.get("hf_token") == "[REDACTED]"
        assert config_in_report.get("inat_token") == "[REDACTED]"
        # Non-sensitive values should not be redacted
        assert config_in_report.get("classification_threshold") == current["classification_threshold"]

    def test_catalog_paths_are_redacted_without_destroying_log_shape(self, app_and_db):
        """Diagnostics preserve structured logs but never include photo roots."""
        import config as cfg

        app, _db = app_and_db
        current = cfg.load()
        current["scan_roots"] = ["/photos/2024"]
        current["darktable_bin"] = "/Applications/darktable-cli"
        cfg.save(current)
        app._log_broadcaster.emit(logging.LogRecord(
            "vireo.test", logging.INFO, __file__, 1,
            "Scanning /photos/2024/bird1.jpg", (), None,
        ))

        with app.test_client() as client:
            response = client.post(
                "/api/report-issue", json={"description": "path redaction"}
            )
        diagnostics = response.get_json()["diagnostics"]
        serialized = json.dumps(diagnostics)

        assert "/photos/2024" not in serialized
        assert "[PHOTO_PATH]" in serialized
        assert isinstance(diagnostics["logs"][-1], dict)
        assert diagnostics["config"]["scan_roots"] == "[REDACTED_PATH]"

    @pytest.mark.parametrize("include_system", [False, True])
    def test_public_draft_never_collects_private_diagnostics(self, client, monkeypatch, include_system):
        import platform

        from web import system

        monkeypatch.setattr(system, "_issue_report_app_state",
                            lambda *_: pytest.fail("unexpected diagnostics collection"))
        monkeypatch.setattr(system, "_application_version", lambda: "0.1.2")
        monkeypatch.setattr(platform, "system", lambda: "Darwin")
        monkeypatch.setattr(platform, "mac_ver", lambda: ("15.1", (), ""))
        monkeypatch.setattr(platform, "machine", lambda: "arm64")
        response = client.post("/api/report-issue", json={
            "action": "draft", "description": "Problem", "include_system": include_system,
        })
        suffix = "\n\nVireo 0.1.2 on macOS 15.1 (arm64)" if include_system else ""
        assert response.get_json() == {"body": "Problem" + suffix}

    def test_legacy_endpoint_is_ignored(self, client):
        from unittest.mock import patch

        import config as cfg

        cfg.save({**cfg.load(), "report_url": "https://example.org/old-receiver"})
        assert "report_url" not in cfg.load()
        assert "report_url" not in cfg.load_strict()
        with patch("urllib.request.urlopen") as post:
            data = {"description": "Local only"}
            report = client.post("/api/report-issue", json=data).get_json()
            assert report["status"] == "download"
            assert "report_url" not in report["diagnostics"]["config"]
            for action in ("send", "submit", "preview"):
                response = client.post("/api/report-issue", json={**data, "action": action})
                assert response.status_code == 400
            post.assert_not_called()

    @pytest.mark.parametrize("options", [
        {"action": "draft", "include_system": "false"},
        {"action": "download", "include_diagnostics": "false"},
    ])
    def test_invalid_options(self, client, options):
        response = client.post("/api/report-issue", json={"description": "test", **options})
        assert response.status_code == 400
