"""The MCP server: Vireo's catalog as tools for Claude Code and friends.

Most tests bind the tools to a Flask test client (no sockets) and check what
they send to the app and what they hand back. The last one is the real
thing: the test app served on a loopback port, ``python vireo/app.py --mcp``
spawned as an MCP client would spawn it, and a stdio session driven with the
SDK's client.
"""

import base64
import io
import json
import os
import shlex
import sys
import threading
import tomllib
from pathlib import Path

import anyio
import mcp_server
import pytest
from mcp import types as mcp_types
from mcp.client.session import ClientSession
from mcp.client.stdio import StdioServerParameters, stdio_client
from mcp.server.mcpserver.exceptions import ToolError
from mcp_server import (
    BAD_TOKEN_MESSAGE,
    NOT_RUNNING_MESSAGE,
    VireoClient,
    build_server,
    connect_info,
    keyword_paths,
    photo_detail,
    photo_summary,
    server_command,
)
from PIL import Image as PILImage
from services import keyword_tagging, photo_ingest
from testing.waits import synchronization_timeout

TOKEN = "test-token-123"
REPO = Path(__file__).resolve().parents[2]
APP = REPO / "vireo" / "app.py"


class FlaskTransport(VireoClient):
    """``VireoClient`` whose requests go through a Flask test client, and
    which records every call so tests can assert the bodies."""

    def __init__(self, app, token=TOKEN):
        super().__init__(base_url="http://test", token=token)
        self._client = app.test_client()
        self._token = token
        self.calls = []

    def request(self, method, path, params=None, json_body=None):
        self.calls.append((method, path, params, json_body))
        response = self._client.open(
            path,
            method=method,
            query_string={k: v for k, v in (params or {}).items() if v is not None},
            json=json_body,
            headers={"X-Vireo-Token": self._token},
        )
        return response.status_code, response.headers, response.get_data()


@pytest.fixture
def mcp(app_and_db):
    app, db = app_and_db
    transport = FlaskTransport(app)
    return build_server(transport), db, transport


def call(server, tool_name, **arguments):
    """Call a tool and return its parsed JSON (or the content blocks)."""
    result = anyio.run(server.call_tool, tool_name, arguments)
    assert not result.is_error, result.content
    if result.content and result.content[0].type == "text":
        return json.loads(result.content[0].text)
    return result.content


def call_blocks(server, tool_name, **arguments):
    """Call a tool that returns several content blocks."""
    result = anyio.run(server.call_tool, tool_name, arguments)
    assert not result.is_error, result.content
    return result.content


def call_error(server, tool_name, **arguments):
    with pytest.raises(ToolError) as excinfo:
        anyio.run(server.call_tool, tool_name, arguments)
    return str(excinfo.value)


def test_tools_are_the_documented_set(mcp):
    server, _, _ = mcp
    names = {tool.name for tool in anyio.run(server.list_tools)}
    assert names == {
        "list_photo_views", "browse_photo_view", "list_library_folders",
        "vireo_status", "list_folders", "get_workflow_guide", "run_subject_audit",
        "get_error_context", "get_recent_errors", "get_job_logs", "get_system_health", "prepare_issue_report",
        "list_collections", "search_keywords", "search_photos",
        "find_photos_by_text", "get_photo", "view_photo", "burst", "list_bursts", "focus_crop",
        "contact_sheet",
        "set_flag", "set_rating", "add_keyword", "remove_keyword",
        "start_import_review", "report_import_review", "get_import_review",
        "get_import_review_queue", "retry_import_review_analysis",
        "prepare_import_proposal", "inspect_import_proposal", "apply_import_proposal",
        "get_species_evidence", "preview_species_assignment", "apply_species_assignment",
        "list_assignment_conflicts", "review_species_assignment", "reject_region", "restore_region",
        "best_of_each_species", "choose_best_photo",
        "start_representative_review", "get_representative_review", "record_representative_preference",
        "get_edit", "suggest_crop", "suggest_tone", "view_edit", "save_edit", "save_edit_copy",
        "list_export_presets", "preview_export", "start_export", "get_job",
        "list_processes", "preview_process", "start_process", "cancel_process",
    }
    for tool in anyio.run(server.list_tools):
        assert tool.description, f"{tool.name} has no description"
        # The context parameter is injected, never asked of the client.
        assert "ctx" not in tool.input_schema["properties"], tool.name


@pytest.mark.parametrize("historical", [False, True])
def test_troubleshooting_tools_only_return_selected_evidence(app_and_db, mcp, monkeypatch, historical):
    app, _ = app_and_db
    server, _, transport = mcp
    private = "/Users/nest/secret.CR3 GPS=1.23 token=private"
    step = {"id": "classify:" + private, "label": private, "status": "failed",
            "error": "Permission denied " + private}
    job = {"id": "selected", "type": "import", "status": "failed", "config": {"path": private},
           "errors": ["No space left on device " + private, private], "summary": private,
           "result": {"error": "Timeout " + private}, "tree" if historical else "steps": [step]}
    monkeypatch.setattr(app._job_runner, "get", lambda key: None if historical else job)

    def history(db, limit, job_id):
        assert limit == 1 and job_id == "selected"
        return [job]

    monkeypatch.setattr(app._job_runner, "get_history", history)
    preview = transport.post_json("/api/jobs/selected/troubleshoot")
    assert "secret" not in json.dumps(preview)
    case_id = preview["case_id"]
    assert len(case_id) == 32 and "selected" not in case_id
    job["errors"].clear()
    transport.calls.clear()
    tools = {tool.name: tool for tool in anyio.run(server.list_tools)}
    for name in ("get_error_context", "get_recent_errors", "get_job_logs", "get_system_health",
                 "prepare_issue_report"):
        assert tools[name].annotations.read_only_hint
    context = call(server, "get_error_context", case_id=case_id)
    assert context["operation"] == "Import photos" and context["outcome"] == "failed"
    assert call(server, "get_recent_errors", case_id=case_id)["clues"] == [
        "timeout", "disk space", "unclassified",
    ]
    assert call(server, "get_job_logs", case_id=case_id)["steps"] == ["identify species (failed) — permission"]
    report = call(server, "prepare_issue_report", case_id=case_id)
    assert preview["summary"] in report["body"]
    assert case_id not in str(report) and "secret" not in str(report)
    assert all(method == "GET" for method, *_ in transport.calls)

    original = transport.get_json

    def probe(path):
        if path.startswith("/api/v1/troubleshooting/"):
            return original(path)
        if path.endswith("disk-health"):
            return {"catalog": {"free": 2**30, "path": private}, "extra": private}
        if path.endswith("models/status"):
            return {"classification": {"ready": True, "model_name": private}}
        if path.endswith("exiftool/status"):
            return {"available": False, "error": private}
        raise mcp_server.VireoError(private)

    monkeypatch.setattr(transport, "get_json", probe)
    health = call(server, "get_system_health", case_id=case_id)
    assert health["catalog"] == "unavailable" and health["free_gib"]["catalog"] == 1
    assert health["classification_ready"] and not health["exiftool_available"]
    assert "secret" not in json.dumps(health)


def test_desktop_troubleshooting_reads_only_the_bundled_guide(monkeypatch, tmp_path):
    monkeypatch.setattr(sys, "_MEIPASS", str(tmp_path), raising=False)
    assert mcp_server._workflow_guide("vireo-troubleshoot") is None
    skill = tmp_path / "skills" / "vireo-troubleshoot" / "SKILL.md"
    skill.parent.mkdir(parents=True)
    skill.write_text("---\nname: test\n---\nBundled instructions", encoding="utf-8")
    assert mcp_server._workflow_guide("vireo-troubleshoot") == "Bundled instructions"


def test_troubleshooting_rejects_unknown_or_stale_cases(app_and_db, mcp, monkeypatch):
    app, _ = app_and_db
    server, _, transport = mcp
    assert "case reference" in call_error(server, "get_job_logs", case_id="../jobs")
    assert not transport.calls
    assert "Case unavailable" in call_error(server, "get_system_health", case_id="a" * 32)
    assert len(transport.calls) == 1
    monkeypatch.setattr(app._job_runner, "get", lambda key: {"type": "import", "status": "running"})
    with pytest.raises(mcp_server.VireoError, match="409"):
        transport.post_json("/api/jobs/active/troubleshoot")


def test_species_tools_advertise_side_effects_to_clients(mcp):
    server, _, _ = mcp
    tools = {tool.name: tool for tool in anyio.run(server.list_tools)}
    for name in ("get_species_evidence", "preview_species_assignment"):
        hints = tools[name].model_dump(by_alias=True)["annotations"]
        assert hints["readOnlyHint"] is True
    hints = tools["apply_species_assignment"].model_dump(by_alias=True)["annotations"]
    assert hints["readOnlyHint"] is False
    assert hints["destructiveHint"] is False


def test_status_reports_version_library_and_count(mcp, monkeypatch):
    server, db, _ = mcp
    # Status never names the catalog path, override or not.
    monkeypatch.delenv("VIREO_URL", raising=False)
    status = call(server, "vireo_status")
    assert status["running"] is True
    assert status["version"]
    assert status["library"]["id"] == db.catalog_key
    assert status["photo_count"] == 3
    assert "db_path" not in status


def test_frozen_status_and_api_versions_match_release_manifest(mcp, monkeypatch, tmp_path):
    """API and connector versions must identify the same packaged desktop release."""
    server, _, transport = mcp
    # A sidecar extracts this synchronized manifest at its PyInstaller root.
    # Distribution metadata from the build environment can be stale.
    manifest = tomllib.loads((REPO / "pyproject.toml").read_text())
    desktop = json.loads((REPO / "src-tauri/tauri.conf.json").read_text())
    expected = desktop["version"]
    assert manifest["project"]["version"] == expected
    (tmp_path / "pyproject.toml").write_bytes((REPO / "pyproject.toml").read_bytes())
    commit = "a" * 40
    (tmp_path / "build-commit.txt").write_text(commit + "\n")
    monkeypatch.setattr(sys, "frozen", True, raising=False)
    monkeypatch.setattr(sys, "_MEIPASS", str(tmp_path), raising=False)
    from web import system

    monkeypatch.setattr(system, "package_version", lambda _: "0.0.0")
    status = call(server, "vireo_status")
    assert status["version"] == expected
    assert status["build_commit"] == commit
    for route in ("/api/version", "/api/v1/version"):
        response = transport._client.get(route, headers={"X-Vireo-Token": TOKEN})
        assert response.status_code == 200
        assert response.get_json() == {"version": expected, "build_commit": commit}


def test_status_omits_db_path_when_an_override_targets_another_instance(mcp, monkeypatch):
    # With VIREO_URL in play the local runtime.json names a different
    # instance's catalog; mixing it into the status misnames the target.
    server, _, _ = mcp
    monkeypatch.setenv("VIREO_URL", "http://127.0.0.1:9999/")
    monkeypatch.setattr(
        mcp_server, "read_runtime_json", lambda: {"db_path": "/wrong/catalog.db"}
    )
    status = call(server, "vireo_status")
    assert "db_path" not in status


def test_no_workspace_switch_tools(mcp):
    server, *_ = mcp
    assert not {"list_workspaces", "activate_workspace"} & {t.name for t in anyio.run(server.list_tools)}



def test_search_photos_returns_trimmed_summaries(mcp):
    server, _, transport = mcp
    data = call(server, "search_photos", per_page=2)
    assert data["total"] == 3
    assert len(data["photos"]) == 2
    photo = data["photos"][0]
    assert {"id", "filename", "folder_id", "rating", "flag", "quality_analyzed",
            "analysis_status", "analysis_reasons", "quality_preliminary"} <= set(photo)
    # Nothing has been processed: not analyzed, and the app says why.
    assert photo["quality_analyzed"] is False
    assert photo["analysis_status"] == "not_run"
    assert photo["analysis_reasons"] == ["detection_not_run"]
    assert photo["quality_preliminary"] is False
    assert "analysis_explanation" not in photo
    for noisy in ("exif_data", "thumb_path", "render_key", "life_list", "xmp_mtime"):
        assert noisy not in photo
    _, path, params, _ = _photos_call(transport)
    assert path == "/api/photos"
    assert params["per_page"] == 2
    # One readiness call for the page, with exactly the page's ids.
    readiness_calls = [c for c in transport.calls if c[1] == mcp_server.READINESS_PATH]
    assert len(readiness_calls) == 1
    assert readiness_calls[0][3] == {"photo_ids": [p["id"] for p in data["photos"]]}


def _photos_call(transport, path="/api/photos"):
    """The latest recorded request to ``path`` (the readiness POST follows it)."""
    return next(c for c in reversed(transport.calls) if c[1] == path)


def test_search_photos_passes_filters_through(mcp):
    server, _, transport = mcp
    data = call(server, "search_photos", rating_min=4, flag="none")
    assert [p["filename"] for p in data["photos"]] == ["bird3.jpg"]
    _, _, params, _ = _photos_call(transport)
    assert params["rating_min"] == 4 and params["flag"] == "none"
    assert "Vireo answered 400" in call_error(server, "search_photos", flag="maybe")


def test_search_photos_caps_the_page_size(mcp):
    server, _, transport = mcp
    call(server, "search_photos", per_page=10_000)
    assert _photos_call(transport)[2]["per_page"] == mcp_server.MAX_PAGE_SIZE


def test_get_photo_trims_and_optionally_includes_exif(mcp):
    server, db, _ = mcp
    pid = db.photos.list_page()[0]["id"]
    detail = call(server, "get_photo", photo_id=pid)
    assert detail["id"] == pid
    assert detail["path"].endswith(detail["filename"])
    assert [k["name"] for k in detail["keywords"]] == ["Cardinal"]
    assert detail["exposure"] == {}
    assert "exif" not in detail and "metadata" not in detail
    with_exif = call(server, "get_photo", photo_id=pid, include_exif=True)
    assert "exif" in with_exif
    assert "Vireo answered 404" in call_error(server, "get_photo", photo_id=999_999)


def test_photo_detail_pulls_exposure_out_of_exif_groups():
    detail = photo_detail({
        "id": 1, "filename": "a.jpg",
        "metadata": {
            "Composite": {"Aperture": 5.6, "ShutterSpeed": "1/2000"},
            "EXIF": {"ExposureTime": "1/2000", "FNumber": 5.6, "FocalLength": "500.0 mm",
                     "Make": "Nikon"},
        },
        "detections": [{"id": 7, "category": "animal", "confidence": 0.9,
                        "detector_model": "md", "x": 0.1}],
        "edit_recipe": '{"adjustments": {}}',
    })
    assert detail["exposure"] == {
        "Aperture": 5.6, "ShutterSpeed": "1/2000", "ExposureTime": "1/2000",
        "FNumber": 5.6, "FocalLength": "500.0 mm",
    }
    assert detail["detections"] == [
        {"id": 7, "category": "animal", "confidence": 0.9, "detector_model": "md"}
    ]
    assert detail["has_edits"] is True and detail["subjects_detected"] == 1
    assert "exif" not in detail


def test_photo_detail_preserves_species_assignment_provenance():
    assignment = {"photo_id": 1, "species": "Robin", "method": "adjacent_frames",
                  "reviewer": "Reviewer", "supporting_photo_ids": [2], "confidence": None}
    assert photo_detail({"id": 1, "species_assignments": [assignment]})["species_assignments"] == [assignment]


def test_species_evidence_tool_uses_exact_scope(mcp):
    server, _, transport = mcp
    result = call(server, "get_species_evidence", photo_ids=[3, 1])
    assert result["photo_ids"] == [3, 1]
    assert [p["id"] for p in result["photos"]] == [3, 1]
    assert result["automatic_assignment_eligible"] is False
    assert transport.calls[-1][1:] == ("/api/photos/species-evidence", None, {"photo_ids": [3, 1]})
    assert "unique" in call_error(server, "get_species_evidence", photo_ids=[1, 1])


def test_species_tools_preview_apply_and_stale_provenance(mcp, app_and_db):
    from test_app import _seed_encounter_cache

    server, db, transport = mcp
    app, _ = app_and_db
    _seed_encounter_cache(app, db, [1, 2, 3])
    db.photo_review.set_flag(1, "flagged")
    db.commit()
    provenance = {"method": "direct_visual", "reviewer": "Test agent", "reason": "Visible plumage"}
    preview = call(server, "preview_species_assignment", photo_ids=[1], species="Robin", provenance=provenance)
    assert db.species_provenance.assignments(1) == []
    assert preview["provenance"]["reviewer"] == "Test agent"
    assert "409" in call_error(server, "apply_species_assignment", photo_ids=[1], species="Robin",
                               provenance=provenance | {"reviewer": "Different reviewer"},
                               preview_token=preview["preview_token"])
    assert db.species_provenance.assignments(1) == []
    result = call(server, "apply_species_assignment", photo_ids=[1], species="Robin", provenance=provenance,
                  preview_token=preview["preview_token"])
    assert result["photo_ids"] == [1]
    assert result["response_mode"] == "compact"
    assert result["undo"]["edit_id"]
    assert db.species_provenance.assignments(1)[0]["reviewer"] == "Test agent"
    assert db.species_provenance.assignments(2) == []
    assert db.photos.get(1)["flag"] == "flagged"
    assert transport.calls[-1][3]["add"] is True
    assert "required" in call_error(server, "apply_species_assignment", photo_ids=[1], species="Robin",
                                    provenance=provenance, preview_token="")
    assert app.test_client().post("/api/undo", json={"edit_id": result["undo"]["edit_id"]}).status_code == 200
    assert db.species_provenance.assignments(1) == []
    assert db.photos.get(1)["flag"] == "flagged"


def test_explicit_subject_view_never_falls_back_to_default_subject(mcp):
    server, _, transport = mcp
    assert "404" in call_error(server, "view_photo", photo_id=1, view="subject", detection_id=99999)
    assert transport.calls[-1][1:3] == ("/photos/1/crop", {"detection_id": 99999})
    assert "requires" in call_error(server, "view_photo", photo_id=1, view="preview", detection_id=99999)


def test_species_preview_binds_existing_assignment_evidence(mcp, app_and_db):
    from test_app import _seed_encounter_cache

    server, db, _ = mcp
    app, _ = app_and_db
    _seed_encounter_cache(app, db, [1, 2])
    keyword = db.keywords.add("Mallard", is_species=True)
    keyword_tagging.tag_photo(db, 1, keyword)
    db.commit()
    provenance = {"method": "direct_visual", "reviewer": "Agent", "reason": "Visible plumage"}
    preview = call(server, "preview_species_assignment", photo_ids=[1], species="Robin", provenance=provenance)
    response = app.test_client().post(f"/api/photos/1/species/{keyword}/provenance", json={
        "method": "direct_visual", "reviewer": "User", "reason": "Updated identification evidence",
    })
    assert response.status_code == 200
    assert "409" in call_error(server, "apply_species_assignment", photo_ids=[1], species="Robin",
                               provenance=provenance, preview_token=preview["preview_token"])
    assignments = db.species_provenance.assignments(1)
    assert len(assignments) == 1
    assert assignments[0]["species"] == "Mallard"
    assert assignments[0]["reviewer"] == "User"


def test_species_tools_preserve_existing_user_evidence_in_mixed_selection(mcp, app_and_db):
    from test_app import _seed_encounter_cache

    server, db, _ = mcp
    app, _ = app_and_db
    _seed_encounter_cache(app, db, [1, 2, 3])
    keyword = db.keywords.add("Robin", is_species=True)
    keyword_tagging.tag_photo(db, 1, keyword)
    db.commit()
    assert app.test_client().post(f"/api/photos/1/species/{keyword}/provenance", json={
        "method": "direct_visual", "reviewer": "User", "reason": "User-reviewed identification",
    }).status_code == 200
    original = db.species_provenance.assignments(1)
    provenance = {"method": "adjacent_frames", "reviewer": "Agent", "reason": "Reviewed sequence",
                  "supporting_photo_ids": [1]}
    preview = call(server, "preview_species_assignment", photo_ids=[1, 2], species="Robin", provenance=provenance)
    assert preview["preserve_existing_provenance"] is True
    assert preview["photos"][0]["additions"] == []
    assert preview["photos"][1]["additions"] == ["Robin"]
    body = {"photo_ids": [1, 2], "source_photo_ids": [1, 2], "species": "Robin", "provenance": provenance,
            "add": True, "preserve_existing_provenance": False, "preview_token": preview["preview_token"]}
    assert app.test_client().post("/api/encounters/species", json=body).status_code == 409
    result = call(server, "apply_species_assignment", photo_ids=[1, 2], species="Robin", provenance=provenance,
                  preview_token=preview["preview_token"])
    assert db.species_provenance.assignments(1) == original
    assert db.species_provenance.assignments(2)[0]["reviewer"] == "Agent"
    assert db.species_provenance.assignments(3) == []
    assert app.test_client().post("/api/undo", json={"edit_id": result["undo"]["edit_id"]}).status_code == 200
    assert db.species_provenance.assignments(1) == original
    assert db.species_provenance.assignments(2) == []


@pytest.mark.parametrize("provenance", [
    {"method": "direct_visual", "reason": "Visible plumage"},
    {"method": "direct_visual", "reviewer": "Agent"},
    {"method": "manual_unspecified", "reviewer": "Agent", "reason": "No inspected evidence"},
    {"method": "model_proposed", "reviewer": "Agent", "reason": "Unreviewed prediction"},
])
def test_species_tools_require_attributed_identification_evidence(mcp, provenance):
    server, _, transport = mcp
    assert "provenance" in call_error(server, "preview_species_assignment", photo_ids=[1],
                                      species="Robin", provenance=provenance)
    assert transport.calls == []


@pytest.mark.parametrize("kind", ["general", "untyped_taxonomy", "genus"])
def test_species_tools_reject_shared_keyword_promotion_or_rebinding(mcp, app_and_db, kind):
    from pipeline import load_results_raw
    from test_app import _seed_encounter_cache

    server, db, _ = mcp
    app, _ = app_and_db
    _seed_encounter_cache(app, db, [1, 2, 3])
    db.conn.executemany("INSERT INTO taxa (id, name, common_name, rank) VALUES (?, ?, ?, ?)", [
        (900001, "Reviewus", "Review bird", "genus"),
        (900002, "Reviewus birdus", "Review bird", "species"),
    ])
    keyword = db.conn.execute(
        "INSERT INTO keywords (name, type, is_species, taxon_id) VALUES ('Review bird', ?, ?, ?)",
        ("general" if kind == "general" else "taxonomy", int(kind == "genus"),
         900001 if kind == "genus" else None),
    ).lastrowid
    db.commit()
    keyword_tagging.tag_photo(db, 3, keyword)
    db.commit()
    original = db.keywords.species_assignment_identity(keyword)
    original_species = db.photo_species.get_species_for_photos([1, 2, 3])
    original_history = db.edit_history.list_recent()
    original_cache = load_results_raw(os.path.dirname(db._db_path), db.catalog_key)
    provenance = {"method": "direct_visual", "reviewer": "Agent", "reason": "Visible plumage"}
    for tool, extra in [("preview_species_assignment", {}), ("apply_species_assignment", {"preview_token": "unused"})]:
        error = call_error(server, tool, photo_ids=[1], species="Review bird", provenance=provenance, **extra)
        assert "409" in error and "keyword management" in error
    assert db.keywords.species_assignment_identity(keyword) == original
    assert db.photo_species.get_species_for_photos([1, 2, 3]) == original_species
    assert db.edit_history.list_recent() == original_history
    assert load_results_raw(os.path.dirname(db._db_path), db.catalog_key) == original_cache


@pytest.mark.parametrize("linked", [False, True])
def test_species_tools_reuse_shared_species_metadata_through_undo_and_redo(mcp, app_and_db, linked):
    from test_app import _seed_encounter_cache

    server, db, _ = mcp
    app, _ = app_and_db
    _seed_encounter_cache(app, db, [1, 2, 3])
    db.conn.execute("INSERT INTO taxa (id, name, common_name, rank) VALUES (900002, 'Reviewus birdus', 'Review bird', 'species')")
    keyword = db.conn.execute(
        "INSERT INTO keywords (name, type, is_species, taxon_id) VALUES ('Review bird', 'taxonomy', ?, ?)",
        (0 if linked else 1, 900002 if linked else None),
    ).lastrowid
    db.commit()
    keyword_tagging.tag_photo(db, 3, keyword)
    db.commit()
    original = db.keywords.species_assignment_identity(keyword)
    outside = db.species_provenance.assignments(3)
    provenance = {"method": "direct_visual", "reviewer": "Agent", "reason": "Visible plumage"}
    preview = call(server, "preview_species_assignment", photo_ids=[1], species="Review bird", provenance=provenance)
    assert preview["preserve_keyword_metadata"] is True
    client = app.test_client()
    body = {"photo_ids": [1], "source_photo_ids": [1], "species": "Review bird", "provenance": provenance,
            "add": True, "preserve_existing_provenance": True, "preserve_keyword_metadata": False,
            "preview_token": preview["preview_token"]}
    assert client.post("/api/encounters/species", json=body).status_code == 409
    result = call(server, "apply_species_assignment", photo_ids=[1], species="Review bird", provenance=provenance,
                  preview_token=preview["preview_token"])
    assert db.keywords.species_assignment_identity(keyword) == original
    assert db.species_provenance.assignments(1)[0]["keyword_id"] == keyword
    assert db.species_provenance.assignments(2) == []
    assert db.species_provenance.assignments(3) == outside
    assert client.post("/api/undo", json={"edit_id": result["undo"]["edit_id"]}).status_code == 200
    assert db.species_provenance.assignments(1) == []
    assert db.keywords.species_assignment_identity(keyword) == original
    assert db.species_provenance.assignments(3) == outside
    assert client.post("/api/redo").status_code == 200
    assert db.species_provenance.assignments(1)[0]["keyword_id"] == keyword
    assert db.keywords.species_assignment_identity(keyword) == original
    assert db.species_provenance.assignments(3) == outside


@pytest.mark.parametrize("method", [[], {}, None, 1, True])
def test_species_tools_reject_non_string_methods_before_http(mcp, method):
    server, _, transport = mcp
    provenance = {"method": method, "reviewer": "Agent", "reason": "Visible plumage"}
    assert "provenance.method must be" in call_error(
        server, "preview_species_assignment", photo_ids=[1], species="Robin", provenance=provenance,
    )
    assert transport.calls == []


def test_photo_summary_takes_analysis_state_from_readiness_not_the_score():
    complete = {"status": "complete", "eligible": True, "reasons": [], "explanation": "done"}
    partial = {"status": "incomplete", "eligible": False,
               "reasons": ["segmentation_incomplete"], "explanation": "missing"}
    assert photo_summary({"id": 1, "quality_score": 0.4}, complete) == {
        "id": 1, "quality_score": 0.4, "quality_analyzed": True,
        "analysis_status": "complete", "analysis_reasons": [], "quality_preliminary": False,
    }
    # A score written mid-run is preliminary, never "analyzed".
    preliminary = photo_summary({"id": 1, "quality_score": 0.4}, partial)
    assert preliminary["quality_analyzed"] is False
    assert preliminary["analysis_status"] == "incomplete"
    assert preliminary["quality_preliminary"] is True
    # A completed detector run without a qualifying subject is complete but ineligible.
    no_subject = {"status": "complete", "eligible": False,
                  "reasons": ["no_qualifying_subject"], "explanation": "review"}
    assert photo_summary({"id": 1}, no_subject)["quality_analyzed"] is False
    # No readiness at all: unknown, with the reason spelled out, and never True.
    unknown = photo_summary({"id": 1, "quality_score": 0.4})
    assert unknown["quality_analyzed"] is False and unknown["analysis_status"] == "unknown"
    assert unknown["quality_preliminary"] is True
    assert unknown["analysis_explanation"] == mcp_server.READINESS_UNCHECKED
    failed = photo_summary({"id": 1}, {"error": "Vireo answered 400: nope"})
    assert failed["analysis_status"] == "unknown" and failed["quality_preliminary"] is False
    assert failed["analysis_explanation"] == "Vireo answered 400: nope"
    assert photo_detail({"id": 1}, readiness=complete)["analysis_explanation"] == "done"
    # Any surfaced quality number (not just quality_score) counts as preliminary
    # when analysis is incomplete: /api/jobs/sharpness writes sharpness while
    # leaving quality_score null, and the mcp response still exposes that
    # number alongside quality_analyzed: false.
    for field in ("sharpness", "subject_sharpness", "subject_size"):
        row = photo_summary({"id": 1, field: 0.5}, partial)
        assert row["quality_preliminary"] is True, field
        assert row[field] == 0.5


def _photo_mid_process(db):
    """A photo as a Process run leaves it between detection and segmentation:
    a detector run, a subject, a stored quality score, but no mask yet."""
    pid = db.photos.list_page()[0]["id"]
    db.detections.save(pid, [{"box": {"x": .1, "y": .1, "w": .6, "h": .6},
                              "confidence": .9, "category": "animal"}], "megadetector-v6")
    db.model_runs.record_detector_run(pid, "megadetector-v6", 1)
    db.commit()
    db.conn.execute("UPDATE photos SET quality_score = 0.4 WHERE id = ?", (pid,))
    db.commit()
    return pid


def test_preliminary_quality_scores_are_not_reported_as_analyzed(mcp, app_and_db):
    """The observed bug: get_photo said quality_analyzed while the app's own
    readiness said segmentation was incomplete. Detail and list must both
    follow the readiness verdict and mark the numbers preliminary."""
    app, _ = app_and_db
    server, db, _ = mcp
    pid = _photo_mid_process(db)
    readiness = app.test_client().post("/api/photos/analysis-readiness", json={"photo_ids": [pid]}).json
    assert (readiness["photos"][0]["status"], readiness["photos"][0]["eligible"]) == ("incomplete", False)

    detail = call(server, "get_photo", photo_id=pid)
    assert detail["quality_score"] == 0.4
    assert detail["quality_analyzed"] is False
    assert detail["analysis_status"] == "incomplete"
    assert detail["analysis_reasons"] == ["segmentation_incomplete"]
    assert detail["quality_preliminary"] is True
    assert detail["analysis_explanation"] == readiness["photos"][0]["explanation"]

    listed = next(p for p in call(server, "search_photos")["photos"] if p["id"] == pid)
    assert listed["quality_score"] == 0.4
    assert {k: listed[k] for k in ("quality_analyzed", "analysis_status", "quality_preliminary")} == {
        k: detail[k] for k in ("quality_analyzed", "analysis_status", "quality_preliminary")
    }
    assert listed["analysis_reasons"] == ["segmentation_incomplete"]


def test_readiness_failure_never_claims_analyzed(mcp, monkeypatch):
    server, db, transport = mcp
    pid = _photo_mid_process(db)
    original = transport.request

    def failing_readiness(method, path, params=None, json_body=None):
        if path == mcp_server.READINESS_PATH:
            return 400, {"Content-Type": "application/json"}, json.dumps({"error": "Every selected photo must be visible"}).encode()
        return original(method, path, params, json_body)

    monkeypatch.setattr(transport, "request", failing_readiness)
    detail = call(server, "get_photo", photo_id=pid)
    assert detail["quality_analyzed"] is False
    assert detail["analysis_status"] == "unknown"
    assert detail["quality_preliminary"] is True
    assert detail["analysis_explanation"] == "Vireo answered 400: Every selected photo must be visible"
    listed = call(server, "search_photos")["photos"]
    assert all(p["analysis_status"] == "unknown" and p["quality_analyzed"] is False for p in listed)
    assert all("Vireo answered 400" in p["analysis_explanation"] for p in listed)


def test_readiness_is_batched_at_the_endpoints_limit():
    from services.analysis_retry import MAX_READINESS_IDS
    assert mcp_server.MAX_READINESS_IDS == MAX_READINESS_IDS
    assert mcp_server.MAX_PAGE_SIZE <= mcp_server.MAX_READINESS_IDS

    class Client:
        calls = []

        def post_json(self, path, body=None):
            self.calls.append(body["photo_ids"])
            return {"photos": [{"photo_id": pid, "status": "complete", "eligible": True,
                                "reasons": [], "explanation": "done"}
                               for pid in body["photo_ids"] if pid != 3]}

    ids = list(range(1, 2 * MAX_READINESS_IDS + 2))
    rows = mcp_server.fetch_readiness(Client(), ids + ids[:5] + ["7", None])
    assert [len(chunk) for chunk in Client.calls] == [MAX_READINESS_IDS, MAX_READINESS_IDS, 1]
    assert rows[1]["eligible"] is True and len(rows) == len(ids)
    # A photo the app left out of its answer is not silently analyzed.
    assert "error" in rows[3] and mcp_server.analysis_fields({}, rows[3])["analysis_status"] == "unknown"


def test_view_photo_thumbnail_returns_the_jpeg(mcp):
    server, db, _ = mcp
    pid = db.photos.list_page()[0]["id"]
    content = call(server, "view_photo", photo_id=pid, view="thumbnail")
    assert content[0].type == "image"
    assert content[0].mime_type == "image/jpeg"
    assert "view must be" in call_error(server, "view_photo", photo_id=pid, view="huge")


def test_view_photo_preview_renders_the_frame(mcp, app_and_db, tmp_path):
    server, db, transport = mcp
    photo = db.photos.list_page()[0]
    photo_dir = tmp_path / "photo_files"
    photo_dir.mkdir()
    with db.transaction():
        db.conn.execute("UPDATE folders SET path=? WHERE id=?", (str(photo_dir), photo["folder_id"]))
    PILImage.new("RGB", (640, 480), (10, 200, 30)).save(photo_dir / photo["filename"], "JPEG")
    content = call(server, "view_photo", photo_id=photo["id"], view="preview")
    assert content[0].type == "image" and content[0].mime_type == "image/jpeg"
    _, path, params, _ = transport.calls[-1]
    assert path == f"/photos/{photo['id']}/preview"
    assert params == {"size": mcp_server.PREVIEW_SIZE}


def test_burst_passes_the_apps_precondition_through(mcp):
    server, db, _ = mcp
    pid = db.photos.list_page()[0]["id"]
    message = call_error(server, "burst", photo_id=pid)
    assert "Vireo answered 404: No neighboring batch photos found" in message



@pytest.mark.parametrize("has_candidate", [True, False])
def test_burst_exposes_provisional_candidate_without_claiming_a_keeper(mcp, monkeypatch, has_candidate):
    from keep_safety import review_ranked_suggestions

    server, _, transport = mcp
    response = {
        "seed_photo_id": 42,
        "cards": [{"id": 42, "filename": "frame.jpg", "rank": 1, "label": "KEEP",
                   "selection_eligible": False, "analysis_status": "incomplete",
                   "analysis_reasons": ["segmentation_incomplete"], "quality": None}]
        if has_candidate else [],
        "best_photo_id": 42,
    }
    review_ranked_suggestions(response)
    paths = []

    def get_json(path, params=None):
        paths.append(path)
        return response

    monkeypatch.setattr(transport, "get_json", get_json)
    result = call(server, "burst", photo_id=42)
    assert paths == ["/api/v1/photos/42/burst-evidence"]
    assert result["ranked_candidate_id"] == (42 if has_candidate else None)
    assert result["ranking_status"] == "provisional"
    if has_candidate:
        # The frame's readiness travels with it, so a null quality is explained.
        frame = result["frames"][0]
        assert frame["selection_eligible"] is False
        assert frame["analysis_status"] == "incomplete"
        assert frame["analysis_reasons"] == ["segmentation_incomplete"]
    assert result["keep_review_message"] == response["keep_review_message"]
    assert result["best_photo_id"] is None
    assert result["best_filename"] is None
    assert result["alternate_ids"] == []
    assert result["suggested_reject_ids"] == []
    if has_candidate:
        frame = result["frames"][0]
        assert frame["label"] == "REVIEW"
        assert frame["automatic_keep_eligible"] is False
        assert frame["keep_status"] == response["cards"][0]["keep_status"]
        assert frame["keep_reasons"] == response["cards"][0]["keep_reasons"]


def test_burst_nulls_quality_fields_on_ineligible_frames(mcp, monkeypatch):
    """The best-batch cleanup leaves ``subject_tenengrad`` (exposed as
    ``sharpness``) in place even when a frame is ineligible, so the burst
    tool nulls every surfaced quality metric itself to match its guidance.
    """
    from keep_safety import review_ranked_suggestions

    server, _, transport = mcp
    response = {
        "seed_photo_id": 42,
        "best_photo_id": 42,
        "cards": [{
            "id": 42, "filename": "frame.jpg", "rank": 1, "label": "KEEP",
            "selection_eligible": False, "analysis_status": "incomplete",
            "analysis_reasons": ["segmentation_incomplete"],
            # None of these should survive on an ineligible frame.
            "quality": 0.72, "quality_pct": 72, "focus": 0.9,
            "focus_basis": "subject", "sharpness": 0.5, "exposure": 0.4,
        }],
    }
    review_ranked_suggestions(response)
    monkeypatch.setattr(transport, "get_json", lambda path, params=None: response)
    frame = call(server, "burst", photo_id=42)["frames"][0]
    assert frame["selection_eligible"] is False
    for key in ("quality", "quality_pct", "focus", "focus_basis",
                "sharpness", "exposure"):
        assert frame[key] is None, f"{key} must be null on an ineligible frame"


def test_burst_keeps_quality_fields_on_eligible_frames(mcp, monkeypatch):
    from keep_safety import review_ranked_suggestions

    server, _, transport = mcp
    response = {
        "seed_photo_id": 42,
        "best_photo_id": 42,
        "cards": [{
            "id": 42, "filename": "frame.jpg", "rank": 1, "label": "KEEP",
            "selection_eligible": True, "analysis_status": "complete",
            "analysis_reasons": [],
            "quality": 0.72, "quality_pct": 72, "focus": 0.9,
            "focus_basis": "subject", "sharpness": 0.5, "exposure": 0.4,
        }],
    }
    review_ranked_suggestions(response)
    monkeypatch.setattr(transport, "get_json", lambda path, params=None: response)
    frame = call(server, "burst", photo_id=42)["frames"][0]
    assert frame["sharpness"] == 0.5
    assert frame["quality"] == 0.72


def test_burst_reports_unscored_frames_and_why(mcp):
    from test_burst_evidence import _folder_id, _seed_burst

    server, db, _ = mcp
    pids = _seed_burst(db, _folder_id(db), 3069, [None, None, None])
    result = call(server, "burst", photo_id=pids[1])
    assert result["scored"] is False and result["unscored_reason"]
    assert result["best_photo_id"] is None
    assert result["coverage"]["with_quality"] == 0
    assert [r["code"] for r in result["review_reasons"]] == ["unanalyzed_frames"]
    assert [f["id"] for f in result["frames"]] == pids
    assert all(f["rank"] is None and f["selection_eligible"] is False for f in result["frames"])


def test_burst_carries_the_evidence_behind_the_ranking(mcp):
    from test_burst_evidence import _folder_id, _seed_burst

    server, db, _ = mcp
    pids = _seed_burst(db, _folder_id(db), 3069, [50, 49])
    result = call(server, "burst", photo_id=pids[0])
    assert result["scored"] is True and result["ranked_candidate_id"] == pids[0]
    assert result["best_photo_id"] is None
    reasons = {r["code"]: r["detail"] for r in result["review_reasons"]}
    assert set(reasons) == {"close_call", "positive_keep_not_validated"}
    assert "DSC_3069.jpg" in reasons["close_call"]
    frame = result["frames"][0]
    assert frame["detection_count"] == 1 and frame["has_mask"] is True
    assert frame["reject_reasons"] == [] and frame["crop_complete"] == 1.0
    assert not any(key.endswith("_url") for key in frame)


def test_sequence_pages_follow_camera_order(mcp):
    from test_burst_evidence import _folder_id, _seed_burst

    server, db, _ = mcp
    pids = _seed_burst(db, _folder_id(db), 3069, [10, 80, 30])
    result = call(server, "burst", photo_id=pids[0], order="sequence", offset=1, limit=2)
    assert [card["id"] for card in result["frames"]] == pids[1:]


def test_burst_reaches_every_frame_of_a_long_burst(mcp):
    from test_burst_evidence import _folder_id, _seed_burst

    server, db, transport = mcp
    pids = _seed_burst(db, _folder_id(db), 3001, list(range(10, 140)))
    db.conn.executemany(
        "UPDATE photos SET timestamp = '2024-03-01T12:00:00' WHERE id = ?", [(pid,) for pid in pids])
    db.commit()
    listed = call(server, "list_bursts", folder_id=_folder_id(db))["bursts"][0]
    assert (listed["frames"], listed["ranked_frames"]) == (130, 120)

    default = call(server, "burst", photo_id=pids[0])
    assert default["count"] == 120 and default["burst_photo_count"] == 130
    seen, offset = [], 0
    while offset is not None:
        page = call(server, "burst", photo_id=pids[0], max_photos=listed["frames"], offset=offset)
        assert page["count"] == 130 and page["coverage"]["with_quality"] == 130
        assert len(page["frames"]) <= mcp_server.DEFAULT_FRAME_PAGE
        seen += [frame["id"] for frame in page["frames"]]
        offset = page["next_offset"]
    assert sorted(seen) == sorted(pids) and len(seen) == 130
    assert transport.calls[-1][2] == {"max_photos": 130}
    assert "at least 2" in call_error(server, "burst", photo_id=pids[0], max_photos=1)
    assert call(server, "burst", photo_id=pids[0], max_photos=1001)["count"] == 130


def test_list_bursts_and_rank_past_both_old_cutoffs(mcp):
    from services import workspace_folders
    from test_burst_evidence import _insert_frames, _mark_quality

    server, db, _ = mcp
    folder = workspace_folders.add_folder(db, "/long-day", name="long-day")
    ids = _insert_frames(db, folder, [f"A{i:05d}_single.jpg" for i in range(5000)]
                         + [f"DSC_{i:04d}.jpg" for i in range(501)])
    _mark_quality(db, ids[-501], 10)
    _mark_quality(db, ids[-1], 80)
    listing = call(server, "list_bursts", folder_id=folder)
    assert listing["photo_count"] == 5501 and listing["photos_in_bursts"] == 501
    (burst,) = listing["bursts"]
    assert burst["frames"] == 501 and burst["ranked_frames"] == 120
    ranked = call(server, "burst", photo_id=burst["seed_photo_id"], max_photos=burst["frames"])
    assert ranked["count"] == 501 and ranked["ranked_candidate_id"] == ids[-1]


def test_burst_default_matches_the_scorers_window():
    from best_batch import DEFAULT_BEST_BATCH_MAX_PHOTOS

    assert mcp_server.DEFAULT_RANKED_FRAMES == DEFAULT_BEST_BATCH_MAX_PHOTOS


def test_burst_reasons_match_the_scorers_codes():
    from burst_evidence import AMBIGUITY_CODES

    assert mcp_server.BURST_REASONS == AMBIGUITY_CODES


def test_list_bursts_filters_counts_and_pages(mcp, monkeypatch):
    from test_burst_evidence import _folder_id, _seed_burst

    server, db, transport = mcp
    folder_id = _folder_id(db)
    clear = _seed_burst(db, folder_id, 3069, [10, 80, 30])
    close = _seed_burst(db, folder_id, 3100, [50, 49], ts_base="2024-03-01T13:00:")
    partial = _seed_burst(db, folder_id, 3200, [60, None], ts_base="2024-03-01T14:00:")
    db.photo_review.set_flag(clear[0], "rejected")
    db.commit()

    data = call(server, "list_bursts", folder_id=folder_id)
    assert transport.calls[-1][1] == f"/api/v1/folders/{folder_id}/bursts"
    assert data["folder"]["id"] == folder_id
    assert data["coverage"]["with_quality"] == 6
    assert data["burst_count"] == data["matching"] == 3
    assert data["next_offset"] is None
    assert data["reason_counts"] == {
        "positive_keep_not_validated": 3, "close_call": 1, "unanalyzed_frames": 1,
    }
    assert data["bursts"][0] == {
        "seed_photo_id": clear[0], "ranked_candidate_id": clear[1], "scored": True,
        "flags": {"none": 2, "flagged": 0, "rejected": 1},
        "first_filename": "DSC_3069.jpg", "last_filename": "DSC_3071.jpg",
        "frames": 3, "ranked_frames": 3, "analyzed_frames": 3,
        "reasons": ["positive_keep_not_validated"],
    }

    def seeds(**kwargs):
        return [b["seed_photo_id"] for b in call(server, "list_bursts", folder_id=folder_id, **kwargs)["bursts"]]

    assert seeds(reasons=["close_call"]) == [close[0]]
    assert seeds(reasons=["close_call", "unanalyzed_frames"]) == [close[0], partial[0]]
    assert seeds(unflagged_only=True) == [close[0], partial[0]]
    assert seeds(reasons=["all_rejected"]) == []
    # Walk multiple server pages even when only one filtered entry is requested.
    monkeypatch.setattr(mcp_server, "MAX_BURST_PAGE", 2)
    filtered = call(server, "list_bursts", folder_id=folder_id, unflagged_only=True, offset=1, limit=1)
    assert [b["seed_photo_id"] for b in filtered["bursts"]] == [partial[0]]
    assert filtered["matching"] == 2 and filtered["reason_counts"] == data["reason_counts"]
    assert [c[2]["offset"] for c in transport.calls[-2:]] == [0, 2]
    first = call(server, "list_bursts", folder_id=folder_id, limit=2)
    assert first["next_offset"] == 2 and len(first["bursts"]) == 2
    rest = call(server, "list_bursts", folder_id=folder_id, limit=2, offset=2)
    assert [b["seed_photo_id"] for b in rest["bursts"]] == [partial[0]] and rest["next_offset"] is None
    # Counts describe the folder, not the page or the filter.
    assert rest["reason_counts"] == data["reason_counts"]
    assert "unknown reasons ['close']" in call_error(server, "list_bursts", folder_id=folder_id, reasons=["close"])
    assert "Vireo answered 404" in call_error(server, "list_bursts", folder_id=999_999)


def test_list_bursts_refuses_to_mix_workspaces_across_pages(mcp, monkeypatch):
    from test_burst_evidence import _folder_id, _seed_burst

    server, db, transport = mcp
    folder = _folder_id(db)
    _seed_burst(db, folder, 1000, [None, None])
    _seed_burst(db, folder, 1010, [None, None])
    monkeypatch.setattr(mcp_server, "MAX_BURST_PAGE", 1)
    original = transport.get_json

    def switch_workspace(path, params):
        data = original(path, params)
        if params["offset"]:
            data["workspace_id"] += 1
        return data

    monkeypatch.setattr(transport, "get_json", switch_workspace)
    assert "library or folder changed" in call_error(server, "list_bursts", folder_id=folder)


def _focus_photo(app, db):
    from test_burst_evidence import _working_copy

    pid = db.photos.list_page()[0]["id"]
    _working_copy(app, db, pid)
    return pid


def _save_boxes(db, pid, *boxes):
    db.detections.save(pid, [
        {"box": dict(zip("xywh", box, strict=True)), "confidence": 0.9 - 0.1 * i, "category": "animal"}
        for i, box in enumerate(boxes)
    ], detector_model="MDV6")
    db.commit()


def _crop(server, **kwargs):
    facts, image = call_blocks(server, "focus_crop", **kwargs)
    assert image.type == "image" and image.mime_type == "image/jpeg"
    with PILImage.open(io.BytesIO(base64.b64decode(image.data))) as decoded:
        return json.loads(facts.text), decoded.size


def test_focus_crop_returns_the_pixels_and_what_they_are(mcp, app_and_db):
    server, db, transport = mcp
    pid = _focus_photo(app_and_db[0], db)
    facts, size = _crop(server, photo_id=pid, size=256)
    assert size == (256, 256)
    assert facts["basis"] == "frame" and facts["subject_clipped"] is None and facts["detection_id"] is None
    assert any("middle of the frame" in note for note in facts["notes"])

    _save_boxes(db, pid, (.1, .2, .2, .2))
    facts, _ = _crop(server, photo_id=pid, size=256)
    assert facts["basis"] == "subject" and facts["center"] == [0.2, 0.3]
    assert facts["source"] == "working_copy" and facts["original_scale"] == 1.0
    assert facts["image_size"] == [3000, 2000] and facts["mask_shaded"] is False
    # The box is 600x400 pixels, so a 256-pixel window cannot hold the animal.
    assert facts["subject_clipped"] is True
    assert any("usually the body" in note for note in facts["notes"])
    assert any("cuts off part of the animal" in note for note in facts["notes"])

    facts, _ = _crop(server, photo_id=pid, size=256, center_x=0.75, center_y=0.25)
    assert facts["basis"] == "point" and facts["center"] == [0.75, 0.25]
    _, path, params, _ = transport.calls[-1]
    assert path == f"/api/v1/photos/{pid}/focus-crop"
    assert params["center"] == "0.75,0.25" and params["basis"] is None


def test_focus_crop_reports_camera_hint_without_claiming_a_subject(mcp, app_and_db):
    from test_one_primary_subject import _af_metadata

    server, db, _ = mcp
    pid = _focus_photo(app_and_db[0], db)
    db.conn.execute("UPDATE photos SET exif_data=? WHERE id=?", (_af_metadata(750, 250), pid))
    db.commit()
    facts, size = _crop(server, photo_id=pid, size=256)
    assert size == (256, 256) and facts["basis"] == "autofocus"
    assert facts["center"] == [.75, .25] and facts["detection_id"] is None
    assert any("camera focus point" in note for note in facts["notes"])


def test_focus_crop_inspects_the_chosen_animal(mcp, app_and_db):
    server, db, _ = mcp
    pid = _focus_photo(app_and_db[0], db)
    _save_boxes(db, pid, (.1, .2, .1, .1), (.6, .6, .1, .1))
    ids = [d["id"] for d in sorted(db.detections.get(pid, min_conf=0), key=lambda d: d["box_x"])]
    for detection_id, center in zip(ids, ([.15, .25], [.65, .65]), strict=True):
        facts, _ = _crop(server, photo_id=pid, detection_id=detection_id)
        assert facts["detection_id"] == detection_id and facts["center"] == pytest.approx(center)


def test_focus_crop_refuses_ambiguous_or_unavailable_requests(mcp, app_and_db):
    server, db, transport = mcp
    pid = _focus_photo(app_and_db[0], db)
    before = len(transport.calls)
    assert "both center_x and center_y" in call_error(server, "focus_crop", photo_id=pid, center_x=0.5)
    assert "not both" in call_error(
        server, "focus_crop", photo_id=pid, center_x=0.5, center_y=0.5, detection_id=1)
    assert len(transport.calls) == before
    assert "between 0 and 1" in call_error(server, "focus_crop", photo_id=pid, center_x=1.5, center_y=0.5)
    assert "Vireo answered 404" in call_error(server, "focus_crop", photo_id=pid, mask=True)
    assert "Vireo answered 404" in call_error(server, "focus_crop", photo_id=999_999)


@pytest.mark.parametrize(("scale", "source", "expected"), [
    ("0.7574", "working_copy", 'source="original"'),
    ("0.5000", "original", "not available"),
    ("unknown", "original", "unknown"),
    ("0.9970", "original", None),
])
def test_focus_crop_notes_downsized_pixels(scale, source, expected):
    facts = mcp_server.focus_crop_facts({
        "X-Vireo-Focus-Basis": "head", "X-Vireo-Focus-Original-Scale": scale,
        "X-Vireo-Focus-Source": source, "X-Vireo-Focus-Subject-Clipped": "0",
    })
    assert facts["original_scale"] == (None if scale == "unknown" else float(scale))
    if expected is None:
        assert facts["notes"] == []
    else:
        assert len(facts["notes"]) == 1 and expected in facts["notes"][0]


def test_focus_crop_notes_say_what_a_photo_eye_crop_and_a_box_center_crop_show():
    base = {"X-Vireo-Focus-Original-Scale": "1.0000", "X-Vireo-Focus-Subject-Clipped": "0"}
    eye = mcp_server.focus_crop_facts(
        {**base, "X-Vireo-Focus-Basis": "photo_eye", "X-Vireo-Focus-Eye-Status": "photo_level"})
    body = mcp_server.focus_crop_facts(
        {**base, "X-Vireo-Focus-Basis": "subject", "X-Vireo-Focus-Eye-Status": "unbound"})

    assert eye["eye_status"] == "photo_level"
    assert len(eye["notes"]) == 1 and "not tied to this subject analysis" in eye["notes"][0]
    assert len(body["notes"]) == 1 and "usually the body" in body["notes"][0]


def test_full_scale_matches_the_routes_downsized_line():
    import inspect

    from focus_crop import prefer_original

    assert inspect.signature(prefer_original).parameters["downsized_below"].default == mcp_server.FULL_SCALE


def test_view_photo_source_shows_the_unedited_frame(mcp, app_and_db):
    server, db, transport = mcp
    pid = _focus_photo(app_and_db[0], db)
    content = call(server, "view_photo", photo_id=pid, view="source")
    assert content[0].type == "image"
    assert transport.calls[-1][1:3] == (
        f"/photos/{pid}/preview", {"size": mcp_server.PREVIEW_SIZE, "view": "source"})


def _sheet(server, **kwargs):
    facts, image = call_blocks(server, "contact_sheet", **kwargs)
    assert image.type == "image" and image.mime_type == "image/jpeg"
    with PILImage.open(io.BytesIO(base64.b64decode(image.data))) as decoded:
        return json.loads(facts.text), decoded.size


def test_contact_sheet_returns_the_facts_then_one_image(mcp, tmp_path):
    server, db, transport = mcp
    pid, _ = _editable_photo(db, tmp_path)
    _save_boxes(db, pid, (.4, .4, .2, .2))
    offline = next(p["id"] for p in db.photos.list_page() if p["filename"] == "bird2.jpg")
    facts, size = _sheet(server, photo_ids=[pid, offline, pid])

    assert list(size) == facts["size"] and facts["view"] == "subject" and facts["unavailable"] == 1
    shown, missing = facts["cells"]
    assert (shown["position"], shown["photo_id"], shown["status"]) == (1, pid, "ok")
    assert (shown["shown"], shown["pixels"]) == ("subject", "preview")
    assert (missing["position"], missing["photo_id"], missing["status"]) == (2, offline, "unavailable")
    assert any(note.startswith(f"Cell 2 (photo {offline}) has no image") for note in facts["notes"])
    assert "focus_crop" in facts["notes"][-1]
    _, path, params, _ = transport.calls[-1]
    assert path == "/api/v1/photos/contact-sheet"
    assert params == {"photo_ids": f"{pid},{offline}", "view": "subject", "columns": None, "labels": None}

    facts, _ = _sheet(server, photo_ids=[pid], view="frame", columns=1, labels=False)
    assert facts["cells"][0]["shown"] == "frame"
    assert transport.calls[-1][2]["labels"] == "0" and transport.calls[-1][2]["columns"] == 1


def test_contact_sheet_can_compare_uncropped_sources(mcp, tmp_path):
    server, db, transport = mcp
    pid, _ = _editable_photo(db, tmp_path)
    facts, _ = _sheet(server, photo_ids=[pid], view="source")
    assert transport.calls[-1][2]["view"] == facts["view"] == "source"
    assert facts["cells"][0]["pixels"] == "unedited_frame"


def test_contact_sheet_refuses_what_it_cannot_draw(mcp):
    server, db, transport = mcp
    from services.contact_sheet import MAX_SHEET_PHOTOS

    assert mcp_server.MAX_SHEET_PHOTOS == MAX_SHEET_PHOTOS
    pid = db.photos.list_page()[0]["id"]
    before = len(transport.calls)
    assert "at least one" in call_error(server, "contact_sheet", photo_ids=[])
    assert "at most 12" in call_error(server, "contact_sheet", photo_ids=list(range(1, 14)))
    assert "view must be" in call_error(server, "contact_sheet", photo_ids=[pid], view="mask")
    assert len(transport.calls) == before
    assert "Vireo answered 403" in call_error(server, "contact_sheet", photo_ids=[pid, 999_999])
    assert "Vireo answered 400" in call_error(server, "contact_sheet", photo_ids=[pid], columns=9)
    with pytest.raises(mcp_server.VireoError, match="older than this connector"):
        mcp_server.contact_sheet_facts({})


def test_burst_tools_are_read_only(mcp):
    server, _, _ = mcp
    tools = {tool.name: tool for tool in anyio.run(server.list_tools)}
    for name in ("list_bursts", "burst", "focus_crop", "contact_sheet"):
        assert tools[name].model_dump(by_alias=True)["annotations"]["readOnlyHint"] is True


def test_a_slow_answer_is_not_reported_as_vireo_being_closed(monkeypatch):
    class Opener:
        def open(self, req, timeout):
            raise TimeoutError("timed out")

    monkeypatch.setattr(mcp_server.urllib.request, "build_opener", lambda *handlers: Opener())
    client = VireoClient(base_url="http://127.0.0.1:9", token=TOKEN, timeout=90)
    with pytest.raises(mcp_server.VireoError) as excinfo:
        client.get_json("/api/v1/folders/1/bursts")
    assert "did not answer in 90 seconds" in str(excinfo.value)
    assert NOT_RUNNING_MESSAGE not in str(excinfo.value)


# -- edits and exports --------------------------------------------------------


def _editable_photo(db, tmp_path, filename="bird1.jpg", size=(640, 480)):
    """A catalog photo whose original exists; returns ``(id, folder)``."""
    row = db.conn.execute("SELECT id, folder_id FROM photos WHERE filename = ?", (filename,)).fetchone()
    folder = tmp_path / "originals"
    folder.mkdir(exist_ok=True)
    PILImage.new("RGB", size, (90, 110, 70)).save(folder / filename, "JPEG")
    db.conn.execute("UPDATE folders SET path = ? WHERE id = ?", (str(folder), row["folder_id"]))
    db.conn.execute("UPDATE photos SET width = ?, height = ? WHERE id = ?", (*size, row["id"]))
    db.commit()
    return row["id"], folder


def test_recipe_names_match_the_apps():
    import inspect
    import re

    import edit_recipe

    source = inspect.getsource(edit_recipe._normalize_adjustments)
    read = set(re.findall(r'adjustments\.get\("([a-z_]+)"', source))
    read |= set(re.findall(r'adjustments\.get\("([a-z_]+)"', inspect.getsource(edit_recipe._normalize_white_balance)))
    known = read | set(edit_recipe._ADJUSTMENT_RANGES) | set(edit_recipe._WHITE_BALANCE_RANGES)
    assert set(mcp_server.ADJUSTMENT_KEYS) == known
    top = (
        inspect.getsource(edit_recipe.normalize_recipe)
        + inspect.getsource(edit_recipe._normalize_geometry)
        + inspect.getsource(edit_recipe._normalize_settings)
    )
    local = inspect.getsource(edit_recipe._normalize_local)
    nested = {
        "crop": set(re.findall(r'crop\["([a-z]+)"\]', inspect.getsource(edit_recipe._normalize_crop))),
        "flip": set(re.findall(r'\("(horizontal)", "(vertical)"\)', top)[0]),
        "adjustments.white_balance": set(edit_recipe._WHITE_BALANCE_RANGES),
        "local.ranges": set(edit_recipe._RANGE_MASK_KEYS),
        "local": set(re.findall(r'local\.get\("([a-z_]+)"', local)),
        "local.mask": set(re.findall(r'mask_in\.get\("([a-z_]+)"', local)),
        "local.regions": set(re.findall(r'entry\.get\("([a-z_]+)"', local)),
    }
    assert {path: set(names) for path, names in mcp_server.NESTED_RECIPE_KEYS.items()} == nested
    assert set(mcp_server.RECIPE_KEYS) == set(re.findall(r'recipe\.get\("([a-z_]+)"', top)) | {"version"}


@pytest.mark.parametrize("recipe", [
    {"exposure": 1}, {"adjustments": {"exposre": 1}},
    {"adjustments": {"exposure": 1, "white_balance": {"temprature": 20}}},
    {"crop": {"x": 0, "y": 0, "w": .5, "h": .5, "aspect": 1}}, {"flip": {"horizontl": True}},
    {"local": {"background_denose": 5}}, {"local": {"mask": {"feathr": 1}}},
    {"local": {"regions": [{"region": "subject", "adjustment": {}}]}},
    {"local": {"ranges": [{"name": "Wings", "region": "subject", "sofness": 10}]}},
])
def test_edit_tools_refuse_names_the_app_would_ignore(mcp, recipe):
    server, db, transport = mcp
    pid = db.photos.list_page()[0]["id"]
    before = len(transport.calls)
    for name, extra in (("view_edit", {}), ("save_edit", {"reason": "test"}), ("save_edit_copy", {"name": "x"}),
                        ("suggest_tone", {})):
        assert "no recipe setting named" in call_error(server, name, photo_id=pid, recipe=recipe, **extra)
    assert len(transport.calls) == before


def test_suggest_crop_frames_the_chosen_animal(mcp, tmp_path):
    server, db, _ = mcp
    pid, _ = _editable_photo(db, tmp_path)
    assert "No animal was detected" in call_error(server, "suggest_crop", photo_id=pid)
    _save_boxes(db, pid, (.4, .4, .1, .1), (.1, .1, .1, .1))
    first = call(server, "suggest_crop", photo_id=pid, margin=0, aspect="1:1")
    assert first["review_reasons"] == ["multiple_subjects"]
    assert first["output_pixels"] == [64, 64] and first["subject_pixels"] == [64, 48]
    assert first["crop"]["x"] == pytest.approx(.4) and first["subject_cut"] is False
    other = next(d["id"] for d in db.detections.get(pid, min_conf=0) if d["id"] != first["detection_id"])
    second = call(server, "suggest_crop", photo_id=pid, margin=0, aspect="1:1", detection_id=other)
    assert second["detection_id"] == other and second["crop"]["x"] == pytest.approx(.1)
    assert second["review_reasons"] == []
    assert "No such animal" in call_error(server, "suggest_crop", photo_id=pid, detection_id=1)
    assert "aspect must be" in call_error(server, "suggest_crop", photo_id=pid, aspect="wide")


def test_crop_surfaces_a_tighter_focus_box_without_promoting_it(mcp, tmp_path):
    server, db, _ = mcp
    pid, _ = _editable_photo(db, tmp_path, size=(1500, 1000))
    tags = {"AFImageWidth": 1500, "AFImageHeight": 1000, "AFAreaXPosition": 750, "AFAreaYPosition": 380}
    db.conn.execute("UPDATE photos SET exif_data=? WHERE id=?", (json.dumps({"MakerNotes": tags}), pid))
    tree = dict(x=.44, y=.13, w=.55, h=.865)
    bird = dict(x=.456, y=.278, w=.132, h=.266)
    db.detections.save(pid, [
        {"box": tree, "confidence": .37, "category": "animal"},
        {"box": bird, "confidence": .147, "category": "animal"},
        {"box": dict(x=.75, y=.35, w=.1, h=.15), "confidence": .17, "category": "animal"},
    ], detector_model="MDV6")
    db.commit()
    auto = call(server, "suggest_crop", photo_id=pid)
    assert auto["subject_box"] == tree and not auto["subject_cut"]
    assert auto["review_reasons"] == ["nested_focus_box", "margin_reduced"]
    assert auto["focus_candidate"] == {"box": bird, "confidence": .147, "retained": False}
    explicit = call(server, "suggest_crop", photo_id=pid, detection_id=auto["detection_id"])
    assert "focus_candidate" not in explicit and explicit["review_reasons"] == ["margin_reduced"]
    portrait = call(server, "suggest_crop", photo_id=pid, aspect="4:5")
    assert "subject_cut" in portrait["review_reasons"]
    assert portrait["subject_cut"] and portrait["aspect"] == "4:5"
    db.conn.execute("UPDATE detections SET frame_id=? WHERE id=?", ("a" * 64, auto["detection_id"]))
    db.commit()
    assert "focus_candidate" not in call(server, "suggest_crop", photo_id=pid)
    db.conn.execute("UPDATE detections SET frame_id=NULL WHERE id=?", (auto["detection_id"],))
    db.conn.execute("UPDATE detections SET subject_verdict='not_animal' WHERE photo_id=? AND detector_confidence=.147",
                    (pid,))
    db.commit()
    assert "focus_candidate" not in call(server, "suggest_crop", photo_id=pid)


def test_crop_can_frame_a_reviewed_box_without_a_detection_or_catalog_writes(mcp, tmp_path):
    server, db, _ = mcp
    pid, _ = _editable_photo(db, tmp_path)
    box = dict(x=.35, y=.25, w=.3, h=.4)
    data = call(server, "suggest_crop", photo_id=pid, subject_box=box, margin=0, aspect="1:1")
    assert data["subject_box"] == data["crop"] == box
    assert data["detection_id"] is None and not data["review_reasons"]
    assert db.detections.get(pid, min_conf=0) == [] and db.get_photo_edit_recipe(pid) is None
    assert "not both" in call_error(server, "suggest_crop", photo_id=pid, subject_box=box, detection_id=22)
    for bad in ({}, {**box, "x": .9}, {**box, "y": True}, {**box, "w": 0}):
        assert call_error(server, "suggest_crop", photo_id=pid, subject_box=bad)


def test_view_edit_compares_the_source_and_two_proposals_without_saving(mcp, tmp_path):
    server, db, _ = mcp
    first, _ = _editable_photo(db, tmp_path)
    alternate = tmp_path / "alternate"
    alternate.mkdir()
    second, _ = _editable_photo(db, alternate, "bird2.jpg")
    crop = {"crop": dict(x=0, y=0, w=.5, h=1)}
    other = {"crop": dict(x=0, y=0, w=1, h=.5)}
    blocks = call_blocks(server, "view_edit", photo_id=first, recipe=crop, compare_with=second, alternate_recipe=other)
    facts = [json.loads(block.text) for block in blocks[::2]]
    assert [(f["photo_id"], f["view"]) for f in facts] == [
        (first, "original"), (first, "proposed"), (second, "alternative")]
    sizes = []
    for image in blocks[1::2]:
        with PILImage.open(io.BytesIO(base64.b64decode(image.data))) as decoded:
            sizes.append(decoded.size)
    assert sizes == [(640, 480), (320, 480), (640, 240)]
    assert all(db.get_photo_edit_recipe(pid) is None for pid in (first, second))
    assert "requires" in call_error(server, "view_edit", photo_id=first, recipe=crop, alternate_recipe=other)
    assert "different photo" in call_error(server, "view_edit", photo_id=first, recipe=crop, compare_with=first)
    assert "without whole_frame" in call_error(server, "view_edit", photo_id=first, recipe=crop,
                                              compare_with=second, whole_frame=True)
    assert "no recipe setting" in call_error(server, "view_edit", photo_id=first, recipe=crop,
                                            compare_with=second, alternate_recipe={"unknown": 1})


def test_suggest_crop_refuses_a_server_that_ignores_the_reviewed_box(mcp, monkeypatch):
    server, db, client = mcp
    pid = db.photos.list_page()[0]["id"]
    monkeypatch.setattr(client, "get_json", lambda *args: {"detection_id": 1, "crop": {}})
    assert "did not apply" in call_error(server, "suggest_crop", photo_id=pid,
                                         subject_box=dict(x=.35, y=.25, w=.3, h=.4))


def test_view_edit_renders_without_saving(mcp, tmp_path):
    server, db, _ = mcp
    pid, _ = _editable_photo(db, tmp_path)
    crop = {"crop": {"x": 0, "y": 0, "w": .5, "h": 1}}

    def rendered(**kwargs):
        facts, image = call_blocks(server, "view_edit", photo_id=pid, recipe=crop, **kwargs)
        assert json.loads(facts.text)["photo_id"] == pid
        with PILImage.open(io.BytesIO(base64.b64decode(image.data))) as decoded:
            return decoded.size

    assert rendered() == (320, 480)
    assert rendered(whole_frame=True) == (640, 480)
    assert db.get_photo_edit_recipe(pid) is None
    tone = call(server, "suggest_tone", photo_id=pid, recipe=crop)
    assert set(tone["adjustments"]) <= set(mcp_server.ADJUSTMENT_KEYS) and tone["style"] == "subject"


def test_save_edit_never_replaces_an_edit_it_did_not_make(mcp, app_and_db):
    server, db, transport = mcp
    pid = db.photos.list_page()[0]["id"]
    recipe = {"adjustments": {"exposure": 0.5}}
    assert "reason" in call_error(server, "save_edit", photo_id=pid, recipe=recipe, reason=" ")
    assert "empty" in call_error(server, "save_edit", photo_id=pid, recipe={}, reason="x")
    saved = call(server, "save_edit", photo_id=pid, recipe=recipe, reason="show wing bars", source="test-model")
    assert db.get_photo_edit_recipe(pid) == saved["recipe"]
    history = db.conn.execute("SELECT description, source, reason FROM edit_history ORDER BY id DESC").fetchone()
    assert tuple(history) == ("Saved photo edit — test-model: show wing bars", "test-model", "show wing bars")

    # Its own edit can be revised; a stale or absent claim to it cannot.
    assert "already has an edit" in call_error(server, "save_edit", photo_id=pid, recipe=recipe, reason="x")
    revised = call(server, "save_edit", photo_id=pid, recipe={"adjustments": {"exposure": 0.7}}, reason="brighter",
                   replaces=saved["recipe"])
    assert "not the one in replaces" in call_error(
        server, "save_edit", photo_id=pid, recipe=recipe, reason="x", replaces=saved["recipe"])
    # A neutral recipe is refused before anything is written, so it cannot clear the edit.
    before = db.conn.execute("SELECT COUNT(*) FROM edit_history").fetchone()[0]
    assert "neutral" in call_error(server, "save_edit", photo_id=pid, recipe={"adjustments": {"exposure": 0}},
                                   reason="x", replaces=revised["recipe"])
    assert db.conn.execute("SELECT COUNT(*) FROM edit_history").fetchone()[0] == before
    assert db.get_photo_edit_recipe(pid) == revised["recipe"]
    assert app_and_db[0].test_client().post("/api/undo").status_code == 200
    assert db.get_photo_edit_recipe(pid) == saved["recipe"]


def test_save_edit_loses_to_an_edit_made_between_its_check_and_its_write(mcp, monkeypatch):
    server, db, transport = mcp
    pid = db.photos.list_page()[0]["id"]
    original = transport.put_json

    def edited_first(path, body):
        db.set_photo_edit_recipe(pid, {"rotation": 90})
        db.commit()
        return original(path, body)

    monkeypatch.setattr(transport, "put_json", edited_first)
    message = call_error(server, "save_edit", photo_id=pid, recipe={"adjustments": {"exposure": 1}}, reason="x")
    assert "409" in message and "edit changed" in message
    assert db.get_photo_edit_recipe(pid)["rotation"] == 90


def test_save_edit_copy_leaves_the_photos_edit_alone(mcp):
    server, db, _ = mcp
    pid = db.photos.list_page()[0]["id"]
    db.set_photo_edit_recipe(pid, {"rotation": 90})
    db.commit()
    for neutral in ({"adjustments": {"exposure": 0}}, {"rotation": 0}):
        assert "neutral" in call_error(server, "save_edit_copy", photo_id=pid, name="Nothing", recipe=neutral)
    copy = call(server, "save_edit_copy", photo_id=pid, name="ID view", recipe={"adjustments": {"exposure": 1}})
    edit = call(server, "get_edit", photo_id=pid)
    assert edit["recipe"]["rotation"] == 90
    assert [(v["id"], v["name"], v["kind"]) for v in edit["versions"]] == [(copy["version_id"], "ID view", "copy")]


def _preset(app, **settings):
    response = app.test_client().post("/api/export/presets", json={
        "name": "Main", "settings": {"metadata_fields": ["species", "rating"], "quality": 85, **settings}})
    assert response.status_code == 200, response.get_json()


def _finished(server, job_id):
    for _ in range(int(synchronization_timeout(20))):
        job = call(server, "get_job", job_id=job_id, wait_seconds=1)
        if job["status"] in mcp_server.TERMINAL_JOB_STATUSES:
            return job
    raise AssertionError(job)


@pytest.mark.parametrize(("fields", "override", "expected"), [
    (None, {}, []),
    (None, {"include_location": True}, ["location"]),
    (["species", "rating"], {}, ["species", "rating"]),
    (["location", "rating"], {}, ["location", "rating"]),
    (["location", "rating"], {"include_location": False}, ["rating"]),
    (["location", "rating"], {"include_location": True}, ["location", "rating"]),
    (["rating"], {"include_location": True}, ["rating", "location"]),
])
def test_export_location_follows_preset_unless_overridden(mcp, app_and_db, tmp_path, fields, override, expected):
    server, db, transport = mcp
    pid, _ = _editable_photo(db, tmp_path)
    db.conn.execute("UPDATE photos SET latitude = 1, longitude = 2 WHERE id = ?", (pid,))
    db.commit()
    if fields is not None:
        _preset(app_and_db[0], metadata_fields=fields)
    preview = call(server, "preview_export", photo_ids=[pid], preset="Main" if fields is not None else None,
                   destination=str(tmp_path / "out"), **override)
    assert preview["metadata"]["requested_fields"] == expected
    assert not any(c[1] == "/api/jobs/export" for c in transport.calls)


def test_mcp_subject_audit_matches_vireo_and_limits_samples(mcp, monkeypatch):
    server, _, transport = mcp
    assert "nonnegative" in call_error(server, "run_subject_audit", offset=-1)
    assert "1 to 50" in call_error(server, "run_subject_audit", limit=100)
    assert not transport.calls
    result = call(server, "run_subject_audit")
    assert result["counts"] == transport.get_json("/api/audit/subjects/counts")
    report = {"findings": [{"id": 1, "stale_mask": True, "stale_score": True},
                           {"id": 2, "unverified_box": True}],
              "review": [{"id": 3}], "references": []}
    monkeypatch.setattr(transport, "get_json", lambda path: report)
    first = call(server, "run_subject_audit", limit=1)
    assert first["totals"] == {"findings": 2, "review": 1, "references": 0}
    assert first["counts"] == {"stale_mask": 1, "stale_score": 1, "unverified_box": 1, "unnamed": 0}
    assert first["findings"] == report["findings"][:1]
    second = call(server, "run_subject_audit", offset=first["next_offset"], limit=1)
    assert second["findings"] == report["findings"][1:]
    assert second["next_offset"] is None and not second["review"]


def test_workflow_guides_are_available_without_catalog_or_personal_files(mcp):
    server, _, transport = mcp
    names = call(server, "get_workflow_guide")["guides"]
    assert set(names) == {p.parent.name for p in (REPO / "skills").glob("*/SKILL.md")}
    for name in names:
        data = call(server, "get_workflow_guide", name=name)
        assert data["name"] == name
        expected = (REPO / "skills" / name / "SKILL.md").read_text(encoding="utf-8")
        assert data["guide"] == expected.split("---\n", 2)[2].strip()
    assert "Choose a guide" in call_error(server, "get_workflow_guide", name="../private")
    assert not transport.calls


def test_export_runs_what_the_preview_described(mcp, app_and_db, tmp_path):
    from metadata import find_exiftool

    server, db, transport = mcp
    _preset(app_and_db[0])
    pid, _ = _editable_photo(db, tmp_path)
    db.conn.execute("UPDATE photos SET latitude = 34.1, longitude = -118.2 WHERE id = ?", (pid,))
    db.commit()
    hidden = 999_999
    out = tmp_path / "out"
    out.mkdir()
    (out / "bird1.jpg").write_bytes(b"already here")

    preview = call(server, "preview_export", photo_ids=[pid, hidden, pid], preset="Main", destination=str(out),
                   include_location=True)
    assert preview["metadata"]["requested_fields"] == ["species", "rating", "location"]
    assert preview["settings"]["quality"] == 85
    assert preview["file_count"] == preview["with_coordinates"] == 1 and preview["without_coordinates"] == []
    assert preview["files"] == [{"photo_id": pid, "path": str(out / "bird1_2.jpg"), "edited": False}]
    assert preview["renamed"][0]["export_name"] == "bird1_2.jpg"
    assert preview["skipped"] == [{"photo_id": hidden, "reason": "not visible in this library"}]
    assert sorted(p.name for p in out.iterdir()) == ["bird1.jpg"]

    started = call(server, "start_export", token=preview["token"])
    job = _finished(server, started["job_id"])
    if find_exiftool():
        assert job["status"] == "completed", job
        assert job["result"]["files"] == [str(out / "bird1_2.jpg")]
        record, = db.photo_exports.records(pid)
        assert record["preset"] == "Main" and record["settings"]["metadata_fields"] == ["species", "rating", "location"]
        assert job["result"]["metadata"]["categories"]["location"]["written"] == 1
    else:
        # The selected metadata cannot be written, so the file is not kept.
        assert job["status"] == "failed" and job["result"]["files"] == []
    assert (out / "bird1.jpg").read_bytes() == b"already here"
    body = next(c[3] for c in reversed(transport.calls) if c[1] == "/api/jobs/export")
    assert body["metadata_fields"] == ["species", "rating", "location"] and body["photo_ids"] == [pid]
    assert "unknown or already used" in call_error(server, "start_export", token=preview["token"])


def test_export_without_metadata_writes_the_listed_files(mcp, tmp_path):
    server, db, _ = mcp
    pid, _ = _editable_photo(db, tmp_path)
    db.conn.execute("UPDATE photos SET latitude = 1, longitude = 2 WHERE id = ?", (pid,))
    db.commit()
    out = tmp_path / "out"
    preview = call(server, "preview_export", photo_ids=[pid], destination=str(out), subfolder="Robin 2024-01-15")
    assert preview["metadata"]["metadata_free"] is True
    assert preview["with_coordinates"] == 1
    job = _finished(server, call(server, "start_export", token=preview["token"])["job_id"])
    assert job["status"] == "completed", job
    assert job["result"]["files"] == [f["path"] for f in preview["files"]]
    with PILImage.open(out / "Robin 2024-01-15" / "bird1.jpg") as image:
        assert 0x8825 not in image.getexif()  # GPSInfo


def _change_export_input(db, pid, change, folder, out):
    if change == "edit":
        db.set_photo_edit_recipe(pid, {"rotation": 90})
    elif change == "coordinates":
        db.conn.execute("UPDATE photos SET latitude = 3, longitude = 4 WHERE id = ?", (pid,))
    elif change == "place":
        keyword_tagging.tag_photo(db, pid, db.keywords.add("Lake Two", kw_type="location"))
    elif change == "species":
        keyword_tagging.tag_photo(db, pid, db.keywords.add("Bald Eagle", is_species=True))
    elif change == "rating":
        db.conn.execute("UPDATE photos SET rating = 5 WHERE id = ?", (pid,))
    elif change == "time":
        db.conn.execute("UPDATE photos SET timestamp = '2020-01-01T00:00:00' WHERE id = ?", (pid,))
    elif change == "source":
        PILImage.new("RGB", (640, 480), (200, 10, 10)).save(folder / "bird1.jpg", "JPEG", quality=50)
    elif change == "same-stat source":
        # Other bytes with the size and modification time kept, as a sync tool can do.
        path = folder / "bird1.jpg"
        before = path.stat()
        path.write_bytes(path.read_bytes()[:-1] + b"x")
        os.utime(path, ns=(before.st_atime_ns, before.st_mtime_ns))
        after = path.stat()
        assert (after.st_size, after.st_mtime_ns) == (before.st_size, before.st_mtime_ns)
    elif change == "camera":
        # Not metadata this export writes, but camera denoising renders from it.
        db.conn.execute("UPDATE photos SET iso = 12800 WHERE id = ?", (pid,))
    elif change == "exif":
        db.conn.execute("UPDATE photos SET exif_data = ? WHERE id = ?", ('{"EXIF": {"LensModel": "x"}}', pid))
    else:
        out.mkdir(exist_ok=True)
        (out / "bird1.jpg").write_bytes(b"in the way")
    db.commit()


@pytest.mark.parametrize("change", [
    "edit", "coordinates", "place", "species", "rating", "time", "source", "camera", "exif", "file in the way",
    pytest.param("same-stat source", marks=pytest.mark.skipif(
        os.name == "nt", reason="Windows reports creation time as ctime and an in-place rewrite keeps the file id")),
])
def test_start_export_refuses_when_the_preview_is_stale(mcp, app_and_db, tmp_path, change):
    """The photo already has coordinates and a rating: new values count, not just presence."""
    server, db, transport = mcp
    _preset(app_and_db[0], metadata_fields=["species", "rating", "capture_date", "capture_time"])
    pid, folder = _editable_photo(db, tmp_path)
    db.conn.execute("UPDATE photos SET latitude = 1, longitude = 2, rating = 3 WHERE id = ?", (pid,))
    db.commit()
    out = tmp_path / "out"
    out.mkdir()
    preview = call(server, "preview_export", photo_ids=[pid], preset="Main", destination=str(out),
                   include_location=True)
    _change_export_input(db, pid, change, folder, out)
    assert "differ from the preview" in call_error(server, "start_export", token=preview["token"])
    assert not any(c[1] == "/api/jobs/export" for c in transport.calls)


@pytest.mark.parametrize("change", ["edit", "coordinates", "species", "source", "camera", "file in the way"])
def test_a_change_after_the_last_check_writes_nothing(mcp, app_and_db, tmp_path, monkeypatch, change):
    """The worker checks what it loaded, so the gap before its read is closed too."""
    server, db, transport = mcp
    _preset(app_and_db[0])
    pid, folder = _editable_photo(db, tmp_path)
    out = tmp_path / "out"
    preview = call(server, "preview_export", photo_ids=[pid], preset="Main", destination=str(out),
                   include_location=True)
    original = transport.post_json

    def changed_first(path, body=None):
        if path == "/api/jobs/export":
            _change_export_input(db, pid, change, folder, out)
        return original(path, body)

    monkeypatch.setattr(transport, "post_json", changed_first)
    job = _finished(server, call(server, "start_export", token=preview["token"])["job_id"])
    assert job["status"] == "failed" and job["result"]["exported"] == 0
    assert "changed since the export was previewed" in job["result"]["errors"][0]
    assert sorted(p.name for p in out.glob("*")) == (["bird1.jpg"] if change == "file in the way" else [])


def test_a_file_that_appears_during_the_run_fails_that_photo(mcp, tmp_path, monkeypatch):
    """Past the worker's own check, the previewed path is still the only one it may write."""
    import export

    server, db, _ = mcp
    pid, _ = _editable_photo(db, tmp_path)
    out = tmp_path / "out"
    preview = call(server, "preview_export", photo_ids=[pid], destination=str(out), include_location=False)
    original = export.load_export_image

    def late_file(*args, **kwargs):
        (out / "bird1.jpg").write_bytes(b"in the way")
        return original(*args, **kwargs)

    monkeypatch.setattr(export, "load_export_image", late_file)
    job = _finished(server, call(server, "start_export", token=preview["token"])["job_id"])
    assert job["status"] == "failed" and job["result"]["exported"] == 0
    assert "appeared after the export was previewed" in job["result"]["errors"][0]
    assert [(p.name, p.read_bytes()) for p in out.iterdir()] == [("bird1.jpg", b"in the way")]


def _add_photo(db, folder, like, name):
    PILImage.new("RGB", (64, 48)).save(folder / name, "JPEG")
    pid = photo_ingest.add_photo(db, folder_id=db.photos.get(like)["folder_id"], filename=name, extension=".jpg",
                                 file_size=10, file_mtime=1.0)
    db.commit()
    return pid


@pytest.mark.parametrize("when", ["before its turn", "while it decodes"])
def test_a_source_replaced_during_the_run_fails_that_photo(mcp, tmp_path, monkeypatch, when):
    import export

    server, db, _ = mcp
    first, folder = _editable_photo(db, tmp_path)
    second = _add_photo(db, folder, first, "bird8.jpg")
    out = tmp_path / "out"
    preview = call(server, "preview_export", photo_ids=[first, second], destination=str(out), include_location=False)
    original = export.load_export_image

    def replacing(photo, *args, **kwargs):
        image = original(photo, *args, **kwargs)
        if photo["id"] == (first if when == "before its turn" else second):
            PILImage.new("RGB", (64, 48), (250, 0, 0)).save(folder / "bird8.jpg", "JPEG")
        return image

    monkeypatch.setattr(export, "load_export_image", replacing)
    job = _finished(server, call(server, "start_export", token=preview["token"])["job_id"])
    assert job["status"] == "failed" and job["result"]["exported"] == 1
    assert job["result"]["errors"] == ["bird8.jpg: source file changed since the export was previewed"]
    assert [p.name for p in out.iterdir()] == ["bird1.jpg"]


def test_export_of_several_photos_writes_every_previewed_path(mcp, tmp_path):
    """Names that collide within one export are planned the same way twice."""
    server, db, _ = mcp
    pid, folder = _editable_photo(db, tmp_path)
    ids = [pid, _add_photo(db, folder, pid, "bird8.jpg"), _add_photo(db, folder, pid, "bird9.jpg")]
    transport_preset = {"name": "Seq", "settings": {"naming_template": "{folder}/shot"}}
    mcp[2].post_json("/api/export/presets", transport_preset)
    preview = call(server, "preview_export", photo_ids=ids, preset="Seq", destination=str(tmp_path / "out"),
                   include_location=False)
    assert len({f["path"] for f in preview["files"]}) == 3
    job = _finished(server, call(server, "start_export", token=preview["token"])["job_id"])
    assert job["status"] == "completed", job
    assert job["result"]["files"] == [f["path"] for f in preview["files"]]


@pytest.mark.parametrize("bad", [
    [], {"x": {"path": "a", "content_key": "b"}}, {"1": "key"}, {"1": {"path": "a"}},
])
def test_export_route_refuses_malformed_expected_content(mcp, tmp_path, bad):
    _, db, transport = mcp
    pid, _ = _editable_photo(db, tmp_path)
    with pytest.raises(mcp_server.VireoError, match="expected_content must map"):
        transport.post_json("/api/jobs/export", {
            "photo_ids": [pid], "destination": str(tmp_path / "out"), "expected_content": bad})


def test_export_refuses_when_a_previewed_photo_left_the_workspace(mcp, tmp_path, monkeypatch):
    server, db, transport = mcp
    pid, _ = _editable_photo(db, tmp_path)
    preview = call(server, "preview_export", photo_ids=[pid], destination=str(tmp_path / "out"))
    original = transport.post_json

    def with_another_photo(path, body=None):
        if path == "/api/jobs/export":
            body = {**body, "photo_ids": [*body["photo_ids"], *(p["id"] for p in db.photos.list_page())]}
        return original(path, body)

    monkeypatch.setattr(transport, "post_json", with_another_photo)
    message = call_error(server, "start_export", token=preview["token"])
    assert "409" in message and "differ from the previewed ones" in message


def test_metadata_left_out_of_an_export_does_not_stale_its_preview(mcp, tmp_path):
    server, db, transport = mcp
    pid, _ = _editable_photo(db, tmp_path)
    preview = call(server, "preview_export", photo_ids=[pid], destination=str(tmp_path / "out"),
                   include_location=False)
    db.conn.execute("UPDATE photos SET rating = 5 WHERE id = ?", (pid,))
    db.commit()
    assert call(server, "start_export", token=preview["token"])["job_id"]


def test_preview_export_refuses_what_it_cannot_describe(mcp, app_and_db, tmp_path, monkeypatch):
    server, db, transport = mcp
    _preset(app_and_db[0])
    pid, folder = _editable_photo(db, tmp_path)
    assert "at least one" in call_error(server, "preview_export", photo_ids=[])
    assert "['Main']" in call_error(server, "preview_export", photo_ids=[pid], preset="Other")
    assert "one photo" in call_error(server, "preview_export", photo_ids=[pid, pid + 1], version_id="x")
    assert "absolute" in call_error(server, "preview_export", photo_ids=[pid], destination="exports")
    (folder / "bird1.jpg").unlink()
    assert "no readable original" in call_error(
        server, "preview_export", photo_ids=[pid], destination=str(tmp_path / "out"))
    monkeypatch.setattr(transport, "post_json", lambda path, body: {"renames": [], "metadata": {}})
    assert "older than this connector" in call_error(
        server, "preview_export", photo_ids=[pid], destination=str(tmp_path / "out"))


def test_export_of_a_virtual_copy_names_that_version(mcp, tmp_path):
    server, db, transport = mcp
    pid, _ = _editable_photo(db, tmp_path)
    copy = call(server, "save_edit_copy", photo_id=pid, name="ID view", recipe={"adjustments": {"exposure": 1}})
    preview = call(server, "preview_export", photo_ids=[pid], destination=str(tmp_path / "out"),
                   version_id=copy["version_id"])
    assert preview["files"][0]["edited"] is True
    body = next(c[3] for c in reversed(transport.calls) if c[1] == "/api/jobs/export/preflight")
    assert body["version_id"] == copy["version_id"] and body["version_revision"]


def test_list_export_presets(mcp, app_and_db):
    _preset(app_and_db[0])
    presets = call(mcp[0], "list_export_presets")["presets"]
    assert [p["name"] for p in presets] == ["Main"]


def test_job_summary_drops_worker_detail_and_cuts_long_lists():
    job = {"id": "j", "type": "export", "status": "failed", "_private": 1, "config": {"photo_ids": [1]},
           "progress": {"current": 2, "total": 3, "current_file": "a.jpg", "noise": 1},
           "errors": [f"e{i}" for i in range(60)], "result": {"exported": 1, "files": list(range(60))}}
    out = mcp_server.job_summary(job)
    assert out["progress"] == {"current": 2, "total": 3, "current_file": "a.jpg"}
    assert len(out["errors"]) == mcp_server.MAX_JOB_LIST and out["error_count"] == 60
    assert len(out["result"]["files"]) == mcp_server.MAX_JOB_LIST and out["result"]["files_total"] == 60
    assert out["result"]["exported"] == 1
    assert "_private" not in out and "config" not in out


def test_job_summary_lists_the_steps():
    job = {"id": "j", "status": "running", "steps": [
        {"id": "detect", "label": "Detect", "status": "running", "progress": {"current": 1, "total": 2},
         "started_at": "x", "summary": None, "error": None, "error_count": 0}]}
    assert mcp_server.job_summary(job)["steps"] == [
        {"id": "detect", "label": "Detect", "status": "running", "progress": {"current": 1, "total": 2},
         "summary": None, "error": None, "error_count": 0}]
    assert mcp_server.job_summary({"id": "j"})["steps"] == []


@pytest.fixture
def process_model(monkeypatch):
    """One downloaded model, and Process jobs that record their params and stop."""
    import models
    import pipeline_job

    model = {"id": "m1", "name": "Test model", "model_str": "x", "model_type": "timm",
             "downloaded": True, "weights_path": "w"}
    monkeypatch.setattr(models, "get_models", lambda: [model])
    monkeypatch.setattr(models, "get_active_model", lambda: model)
    runs = []

    def fake(job, runner, db_path, workspace_id, params, **kwargs):
        runs.append(params)
        return {"ok": True}

    monkeypatch.setattr(pipeline_job, "run_pipeline_job", fake)
    return runs


def _process_id(server, name="Full"):
    return next(p["id"] for p in call(server, "list_processes")["processes"] if p["name"] == name)


def test_list_processes_names_the_stages_each_runs(mcp):
    server, db, _ = mcp
    listed = call(server, "list_processes")
    stages = {p["name"]: p["stages"] for p in listed["processes"]}
    assert listed["default_process_id"] is None or isinstance(listed["default_process_id"], int)
    assert stages["Full"] == {"classify": True, "masks": True, "eye_keypoints": True, "group": True, "misses": True}
    # Its species review is written by the group stage, with grouping itself off.
    assert stages["Identify birds"] == {
        "classify": True, "masks": False, "eye_keypoints": False, "group": True, "misses": False}
    assert not any(stages["Quick look"].values())


def test_start_process_runs_what_the_preview_described(mcp, process_model):
    server, db, transport = mcp
    ids = sorted(db.photos.get_ids())
    preview = call(server, "preview_process", process_id=_process_id(server), photo_ids=[*ids[:2], ids[0]],
                   skip=["group", "eye_keypoints", "misses"], reclassify=True)
    assert preview["photo_count"] == 2
    assert preview["models"] == [{"id": "m1", "name": "Test model"}]
    assert preview["marks_misses"] is False
    assert preview["stages"]["Extract"]["state"] == "will-run"
    assert preview["stages"]["EyeKeypoints"]["state"] == preview["stages"]["Group"]["state"] == "will-skip"
    assert len(preview["replaces"]) == 1 and "up to 0 accepted or rejected predictions" in preview["replaces"][0]
    started = call(server, "start_process", token=preview["token"])
    job = call(server, "get_job", job_id=started["job_id"], wait_seconds=int(synchronization_timeout(20)))
    assert job["status"] == "completed", job
    params, = process_model
    assert params.reclassify and params.model_ids == ["m1"]
    assert params.skip_regroup and params.skip_eye_keypoints and params.eye_detect_override is False
    assert params.miss_enabled is False and not params.skip_classify and not params.skip_extract_masks
    rules = next(c["rules"] for c in db.collections.list_all() if c["id"] == params.collection_id)
    assert json.loads(rules)[0]["value"] == ids[:2]
    assert "already used" in call_error(server, "start_process", token=preview["token"])


def test_preview_process_starts_nothing(mcp, process_model):
    server, db, transport = mcp
    before = len(db.collections.list_all())
    call(server, "preview_process", process_id=_process_id(server), folder_id=db.folders.id_by_path("/photos/2024"))
    assert not any(path.startswith("/api/jobs/pipeline") for _, path, _, _ in transport.calls)
    assert len(db.collections.list_all()) == before and process_model == []


@pytest.mark.parametrize("process, skip, replaced", [
    ("Full", [], True), ("Identify birds", [], True), ("Full", ["group"], False), ("Quick look", [], False),
])
def test_preview_process_says_when_the_latest_review_is_replaced(mcp, process_model, process, skip, replaced):
    server, db, _ = mcp
    preview = call(server, "preview_process", process_id=_process_id(server, process),
                   photo_ids=sorted(db.photos.get_ids()), skip=skip)
    assert bool(preview["replaces"]) is replaced
    assert all("latest review results" in item for item in preview["replaces"])


@pytest.mark.parametrize("change", ["photos", "edited process", "deleted process", "model", "membership"])
def test_start_process_compares_the_run_with_its_preview(mcp, process_model, monkeypatch, change):
    import models

    server, db, _ = mcp
    ids = sorted(db.photos.get_ids())
    album = db.collections.add("Album", json.dumps([{"field": "photo_ids", "value": ids[:2]}]))
    db.commit()
    process_id = _process_id(server)
    preview = call(server, "preview_process", process_id=process_id, collection_id=album, skip=["group"])
    if change == "photos":
        db.conn.execute("UPDATE collections SET rules = ? WHERE id = ?",
                        (json.dumps([{"field": "photo_ids", "value": ids}]), album))
        db.commit()
    elif change == "model":
        monkeypatch.setattr(models, "get_models", lambda: [])
    elif change == "membership":
        db.conn.execute("DELETE FROM workspace_folders")
        db.commit()
    else:
        # The preview spelled the stages out, so the saved process no longer matters.
        with db.transaction():
            if change == "deleted process":
                db.processes.delete(process_id)
            else:
                db.processes.update(process_id, db.processes.get(process_id), name="Full", skip_classify=True,
                                    skip_extract_masks=None, skip_eye_keypoints=None, skip_regroup=None,
                                    miss_enabled=None, review_mode=None)
        started = call(server, "start_process", token=preview["token"])
        call(server, "get_job", job_id=started["job_id"], wait_seconds=int(synchronization_timeout(20)))
        assert process_model[0].skip_classify is False
        return
    assert call_error(server, "start_process", token=preview["token"])
    assert process_model == []


def test_a_scope_that_changes_after_the_comparison_starts_nothing(mcp, process_model):
    server, db, transport = mcp
    ids = sorted(db.photos.get_ids())
    album = db.collections.add("Album", json.dumps([{"field": "photo_ids", "value": ids[:2]}]))
    db.commit()
    preview = call(server, "preview_process", process_id=_process_id(server), collection_id=album)
    original = transport.request

    def request(method, path, params=None, json_body=None):
        if path == "/api/jobs/pipeline":
            db.conn.execute("UPDATE collections SET rules = ? WHERE id = ?",
                            (json.dumps([{"field": "photo_ids", "value": ids}]), album))
            db.commit()
        return original(method, path, params, json_body)

    transport.request = request
    assert "(the photos in scope)" in call_error(server, "start_process", token=preview["token"])
    assert process_model == []


def test_preview_process_refuses_what_it_cannot_describe(mcp, process_model, monkeypatch):
    server, db, transport = mcp
    process_id = _process_id(server)
    ids = sorted(db.photos.get_ids())
    assert "exactly one" in call_error(server, "preview_process", process_id=process_id)
    assert "exactly one" in call_error(server, "preview_process", process_id=process_id, photo_ids=ids, folder_id=1)
    assert "no stage named" in call_error(server, "preview_process", process_id=process_id, photo_ids=ids, skip=["sam"])
    assert "Full" in call_error(server, "preview_process", process_id=9999, photo_ids=ids)
    empty = db.collections.add("Empty", json.dumps([{"field": "photo_ids", "value": []}]))
    db.commit()
    assert "no photos" in call_error(server, "preview_process", process_id=process_id, collection_id=empty)
    plan = transport.post_json
    monkeypatch.setattr(transport, "post_json", lambda path, body=None: {
        key: value for key, value in plan(path, body).items() if key != "run"})
    assert "older than this connector" in call_error(server, "preview_process", process_id=process_id, photo_ids=ids)


def test_preview_process_lists_unfinished_imports_and_runs(mcp, process_model, monkeypatch):
    server, db, transport = mcp
    jobs = [
        {"id": "a", "type": "pipeline", "status": "running", "workspace_id": 1, "config": {"collection_name": "Trip"}},
        {"id": "b", "type": "import-photos", "status": "queued", "workspace_id": 1, "config": None},
        {"id": "c", "type": "pipeline", "status": "completed", "workspace_id": 1},
        {"id": "d", "type": "new_images_walk", "status": "running", "workspace_id": 1},
    ]
    get = transport.get_json
    monkeypatch.setattr(transport, "get_json", lambda path, params=None: (
        {"active": jobs} if path == "/api/jobs" else get(path, params)))
    preview = call(server, "preview_process", process_id=_process_id(server), photo_ids=sorted(db.photos.get_ids()))
    for job in preview["unfinished_jobs"]:
        assert job["catalog_id"] == job["workspace_id"] == 1
    assert [(j["id"], j["scope"]) for j in preview["unfinished_jobs"]] == [("a", "Trip"), ("b", None)]


def test_cancel_process_stops_only_process_runs(mcp, monkeypatch):
    server, _, transport = mcp
    jobs = {"/api/jobs/p1": {"id": "p1", "type": "pipeline"}, "/api/jobs/e1": {"id": "e1", "type": "export"}}
    posted = []
    monkeypatch.setattr(transport, "get_json", lambda path, params=None: jobs[path])
    monkeypatch.setattr(transport, "post_json", lambda path, body=None: posted.append(path) or {})
    assert call(server, "cancel_process", job_id="p1") == {"job_id": "p1", "cancel_requested": True}
    assert "not a Process run" in call_error(server, "cancel_process", job_id="e1")
    assert posted == ["/api/jobs/p1/cancel"]


def test_get_job_reports_an_unknown_job(mcp):
    assert "Vireo answered 404" in call_error(mcp[0], "get_job", job_id="export/../nope")


def test_region_tools_advertise_that_they_can_delete_predictions(mcp):
    # Either one can withdraw a reviewer's keep, which deletes the region's
    # unreviewed predictions.
    tools = {tool.name: tool.model_dump(by_alias=True)["annotations"] for tool in anyio.run(mcp[0].list_tools)}
    for name in ("reject_region", "restore_region"):
        assert tools[name]["readOnlyHint"] is False and tools[name]["destructiveHint"] is True, name


def test_edit_and_export_tools_advertise_side_effects(mcp):
    tools = {tool.name: tool.model_dump(by_alias=True)["annotations"] for tool in anyio.run(mcp[0].list_tools)}
    for name in ("get_edit", "suggest_crop", "suggest_tone", "view_edit", "list_export_presets",
                 "preview_export", "get_job", "list_processes", "preview_process"):
        assert tools[name]["readOnlyHint"] is True, name
    assert tools["start_process"]["destructiveHint"] is True
    assert tools["cancel_process"]["readOnlyHint"] is False
    for name in ("save_edit", "save_edit_copy", "start_export"):
        assert tools[name]["readOnlyHint"] is False and tools[name]["destructiveHint"] is False, name


def _eagles(db):
    """Two confirmed eagle photos a year apart; returns their ids."""
    from services import keyword_tagging, photo_ingest

    folder_id = db.folders.id_by_path("/photos/2024")
    ids = []
    for name, stamp in (("eagle24.jpg", "2024-03-01T08:00:00"), ("eagle25.jpg", "2025-03-01T08:00:00")):
        pid = photo_ingest.add_photo(
            db, folder_id=folder_id, filename=name, extension=".jpg",
            file_size=10, file_mtime=1.0, timestamp=stamp,
        )
        keyword_tagging.tag_photo(db, pid, db.keywords.add("Bald Eagle", is_species=True))
        ids.append(pid)
    db.commit()
    return ids


def test_representative_tools_require_a_confirmed_pair_in_the_active_catalog(mcp, monkeypatch):
    import representative_jobs

    server, db, transport = mcp
    old, new = _eagles(db)
    species = "Bald Eagle"
    query = call(server, "get_representative_review", species=species)
    assert query["pending"] == [] and query["examples"] == 0
    assert "destination" not in query and not query["excluded"]
    tool = "record_representative_preference"
    args = dict(catalog=query["catalog"], species=species, preferred=old, other=new,
                reason="More of the body is visible.", criterion="visibility", user_confirmed=True)
    for change in ({"user_confirmed": False}, {"catalog": db.catalog_key + 1}, {"criterion": "unknown"},
                   {"other": old}, {"species": "Osprey"}):
        assert call_error(server, tool, **{**args, **change})
    assert call(server, "get_representative_review", species=species)["examples"] == 0
    assert call(server, tool, **args)["preferred"] == old
    updated = call(server, "get_representative_review", species=species)
    assert updated["examples"] == 1 and updated["weights"]["visibility"] > query["weights"]["visibility"]
    assert db.species_curation.get_highlights(species) == {}
    monkeypatch.setattr(representative_jobs, "start", lambda *args, **kwargs: "job-1")
    assert call(server, "start_representative_review", species=species)["job_id"] == "job-1"
    assert transport.calls[-1][3] == {"species": species}
    assert call_error(server, "start_representative_review", species=" ")


def test_best_tools_list_choose_and_scope_by_date(mcp):
    server, db, transport = mcp
    old, new = _eagles(db)

    listed = call(server, "best_of_each_species", species="Bald Eagle", per_species=5)

    eagle = listed["species"][0]
    assert {p["id"] for p in eagle["photos"]} == {old, new}
    assert eagle["decision"]["kind"] in ("score", "unanalyzed")

    chosen = call(
        server, "choose_best_photo", species="Bald Eagle", photo_id=old,
        over=[new], reason="sharper eye", source="claude",
    )

    assert chosen["over"] == [new]
    assert chosen["superseded"] == []
    assert transport.calls[-1][3] == {
        "species": "Bald Eagle", "photo_id": old, "reason": "sharper eye",
        "over": [new], "source": "claude", "check_library": True,
    }
    listed = call(server, "best_of_each_species", species="Bald Eagle")
    decision = listed["species"][0]["decision"]
    assert (decision["kind"], decision["photo_id"]) == ("highlight", old)
    assert (decision["source"], decision["reason"]) == ("claude", "sharper eye")

    year = call(
        server, "best_of_each_species", species="Bald Eagle",
        date_from="2025-01-01", date_to="2025-12-31",
    )
    assert [p["id"] for p in year["species"][0]["photos"]] == [new]
    assert year["species"][0]["decision"]["kind"] != "highlight"


def test_best_of_each_species_reports_missing_folders_and_distinct_bursts(mcp):
    server, db, transport = mcp
    _eagles(db)

    listed = call(server, "best_of_each_species", per_species=5, distinct_bursts=True)

    assert transport.calls[-1][2]["distinct_bursts"] == "1"
    eagle = listed["species"][0]
    assert [p["burst_frame_count"] for p in eagle["photos"]] == [1, 1]
    assert eagle["distinct_photo_count"] == 2
    assert listed["meta"]["missing_folders"]["photo_count"] == 0

    db.conn.execute("UPDATE folders SET status = 'missing'")
    db.commit()
    listed = call(server, "best_of_each_species")

    assert listed["species"] == []
    missing = listed["meta"]["missing_folders"]
    # The two eagles and the fixture's three untagged photos.
    assert (missing["photo_count"], missing["species"]) == (5, ["Bald Eagle"])
    assert missing["folders"][0]["path"] == "/photos/2024"
    assert "their folders are offline (/photos/2024 and 1 more)" in missing["note"]


def test_choose_best_photo_requires_a_reason_and_reports_the_apps_refusal(mcp):
    server, db, _ = mcp
    old, _new = _eagles(db)

    assert "reason" in call_error(
        server, "choose_best_photo", species="Bald Eagle", photo_id=old, reason=" ",
    )
    assert "confirm the species" in call_error(
        server, "choose_best_photo", species="Osprey", photo_id=old, reason="best",
    )


def test_choose_best_photo_names_the_library_photos_it_was_not_compared_with(mcp):
    server, db, _ = mcp
    old, new = _eagles(db)

    error = call_error(
        server, "choose_best_photo", species="Bald Eagle", photo_id=old, reason="best of the trip",
    )

    assert "Nothing was saved" in error
    assert str(new) in error
    assert db.species_curation.get_highlights("Bald Eagle") == {}


def test_best_tools_advertise_side_effects_to_clients(mcp):
    server, _, _ = mcp
    tools = {tool.name: tool for tool in anyio.run(server.list_tools)}
    hints = tools["best_of_each_species"].model_dump(by_alias=True)["annotations"]
    assert hints["readOnlyHint"] is True
    hints = tools["choose_best_photo"].model_dump(by_alias=True)["annotations"]
    assert hints["readOnlyHint"] is False
    assert hints["destructiveHint"] is False


def test_set_flag_writes_only_what_the_route_persists(mcp):
    # Omitted provenance preserves the ordinary manual-write payload.
    server, db, transport = mcp
    pid = db.photos.list_page()[0]["id"]
    result = call(server, "set_flag", photo_ids=[pid], flag="rejected")
    assert result == {"updated": 1, "flag": "rejected"}
    method, path, _, body = transport.calls[-1]
    assert (method, path) == ("POST", "/api/batch/flag")
    assert body == {"photo_ids": [pid], "flag": "rejected"}
    assert db.photos.get(pid)["flag"] == "rejected"
    assert "Vireo answered 400" in call_error(server, "set_flag", photo_ids=[pid], flag="maybe")


def test_set_flag_reports_species_a_pick_now_leads(mcp):
    server, db, transport = mcp
    pid = db.photos.list_page()[0]["id"]
    result = call(server, "set_flag", photo_ids=[pid], flag="flagged")
    assert result == {"updated": 1, "flag": "flagged", "leader_changes": []}
    assert transport.calls[-1][3]["report_leader_changes"] is True


def test_set_flag_tool_advertises_supported_provenance(mcp):
    server, _, _ = mcp
    tools = {tool.name: tool for tool in anyio.run(server.list_tools)}
    assert set(tools["set_flag"].input_schema["properties"]) == {"photo_ids", "flag", "source", "reason"}


def test_set_rating_writes_the_rating(mcp):
    server, db, _ = mcp
    pid = db.photos.list_page()[1]["id"]
    assert call(server, "set_rating", photo_ids=[pid], rating=4) == {"updated": 1, "rating": 4}
    assert db.photos.get(pid)["rating"] == 4
    assert "Vireo answered 400" in call_error(server, "set_rating", photo_ids=[pid], rating=9)


def test_add_and_remove_keyword(mcp):
    server, db, _ = mcp
    pid = db.photos.list_page()[2]["id"]
    added = call(server, "add_keyword", photo_ids=[pid], name="Great horned owl")
    keyword_id = added["keyword_id"]
    assert "Great horned owl" in [k["name"] for k in db.photo_keywords.get_for_photo(pid)]
    call(server, "add_keyword", photo_ids=[pid], keyword_id=keyword_id)
    call(server, "remove_keyword", photo_ids=[pid], keyword_id=keyword_id)
    assert "Great horned owl" not in [k["name"] for k in db.photo_keywords.get_for_photo(pid)]
    assert "keyword name or keyword_id" in call_error(server, "add_keyword", photo_ids=[pid])


def test_search_keywords_matches_substrings_and_builds_paths(mcp):
    server, db, _ = mcp
    parent = db.keywords.add("Owls")
    child = db.keywords.add("Barn owl", parent_id=parent)
    # The tree holds keywords used by photos in the workspace plus their
    # ancestors, so tagging the child surfaces the parent too.
    keyword_tagging.tag_photo(db, db.photos.list_page()[0]["id"], child)
    db.commit()
    found = call(server, "search_keywords", query="owl")
    assert found["total_matches"] == 2
    assert {k["path"] for k in found["keywords"]} == {"Owls", "Owls / Barn owl"}
    top_level = call(server, "search_keywords")
    assert all(k["parent_id"] is None for k in top_level["keywords"])
    assert {"Cardinal", "Sparrow", "Owls"} <= {k["name"] for k in top_level["keywords"]}


def test_keyword_paths_survive_a_parent_cycle():
    rows = [{"id": 1, "name": "a", "parent_id": 2}, {"id": 2, "name": "b", "parent_id": 1}]
    assert [k["path"] for k in keyword_paths(rows)] == ["b / a", "a / b"]


def test_list_folders_filters_on_path(mcp):
    server, _, _ = mcp
    everything = call(server, "list_folders")
    assert everything["total"] == 2
    january = call(server, "list_folders", query="JANUARY")
    assert [f["name"] for f in january["folders"]] == ["January"]
    assert set(january["folders"][0]) <= set(mcp_server._FOLDER_KEYS)
    for folder in everything["folders"]:
        assert folder["is_library_root"] == folder["is_workspace_root"]


def test_list_collections_parses_rules(mcp):
    server, _, _ = mcp
    listing = call(server, "list_collections")
    for collection in listing["collections"]:
        assert not isinstance(collection["rules"], str)
        assert "visual_json" not in collection


def test_not_running_is_one_plain_message(tmp_path, monkeypatch):
    monkeypatch.delenv("VIREO_URL", raising=False)
    monkeypatch.delenv("VIREO_TOKEN", raising=False)
    monkeypatch.setattr(mcp_server, "read_runtime_json", lambda: None)
    server = build_server(VireoClient())
    assert NOT_RUNNING_MESSAGE in call_error(server, "vireo_status")

    # A runtime.json pointing at a dead port reads the same.
    import socket
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    monkeypatch.setattr(mcp_server, "read_runtime_json", lambda: {"port": port, "token": "x"})
    assert NOT_RUNNING_MESSAGE in call_error(server, "vireo_status")


def test_wrong_token_is_explained(app_and_db):
    app, _ = app_and_db
    server = build_server(FlaskTransport(app, token="wrong"))
    assert BAD_TOKEN_MESSAGE in call_error(server, "vireo_status")


def test_client_resolves_runtime_json_per_request(monkeypatch):
    monkeypatch.delenv("VIREO_URL", raising=False)
    monkeypatch.delenv("VIREO_TOKEN", raising=False)
    monkeypatch.setattr(mcp_server, "read_runtime_json", lambda: {"port": 4321, "token": "abc"})
    assert VireoClient()._resolve() == ("http://127.0.0.1:4321", "abc")
    monkeypatch.setenv("VIREO_URL", "http://127.0.0.1:9/")
    monkeypatch.setenv("VIREO_TOKEN", "env")
    assert VireoClient()._resolve() == ("http://127.0.0.1:9", "env")


def test_vireo_url_without_token_never_borrows_the_local_token(monkeypatch):
    # VIREO_URL alone used to fall back to the runtime.json token, which
    # would send the live catalog credential to whatever URL a typo named.
    monkeypatch.setenv("VIREO_URL", "http://evil.example.com/")
    monkeypatch.delenv("VIREO_TOKEN", raising=False)
    monkeypatch.setattr(
        mcp_server, "read_runtime_json",
        lambda: {"port": 4321, "token": "live-secret"},
    )
    with pytest.raises(mcp_server.VireoError) as excinfo:
        VireoClient()._resolve()
    assert mcp_server.UNPAIRED_URL_MESSAGE in str(excinfo.value)


@pytest.mark.parametrize("bad_url", [
    "http://evil.example.com/",
    "http://192.0.2.1/",
    "http://localhost:9000",
    "http://user@127.0.0.1:9000/",
    "http://127.0.0.1:9000/path",
    "https://127.0.0.1:9/",
    "file:///etc/hosts",
])
def test_vireo_url_must_be_loopback_http(monkeypatch, bad_url):
    monkeypatch.setenv("VIREO_URL", bad_url)
    monkeypatch.setenv("VIREO_TOKEN", "paired")
    with pytest.raises(mcp_server.VireoError) as excinfo:
        VireoClient()._resolve()
    assert mcp_server.NON_LOOPBACK_URL_MESSAGE in str(excinfo.value)


@pytest.mark.parametrize("good_url,expected", [
    ("http://127.0.0.1:9/", "http://127.0.0.1:9"),
    ("http://[::1]:9000/", "http://[::1]:9000"),
])
def test_vireo_url_accepts_each_loopback_form(monkeypatch, good_url, expected):
    monkeypatch.setenv("VIREO_URL", good_url)
    monkeypatch.setenv("VIREO_TOKEN", "paired")
    assert VireoClient()._resolve() == (expected, "paired")


@pytest.mark.parametrize("platform", ["darwin", "linux", "win32"])
def test_server_command_for_checkout_and_frozen_build(monkeypatch, platform):
    monkeypatch.setattr(sys, "platform", platform)
    assert server_command() == [sys.executable, str(APP), "--mcp"]
    monkeypatch.setattr(sys, "frozen", True, raising=False)
    monkeypatch.setattr(sys, "executable", "/Applications/Vireo.app/Contents/MacOS/vireo-server")
    assert server_command() == ["/Applications/Vireo.app/Contents/MacOS/vireo-server", "--mcp"]
    info = connect_info()
    prefix = "& 'claude' 'mcp' 'add' 'vireo' '--' " if platform == "win32" else "claude mcp add vireo -- "
    assert info["claude_code"].startswith(prefix)
    assert info["claude_desktop"] == {"mcpServers": {"vireo": {
        "command": "/Applications/Vireo.app/Contents/MacOS/vireo-server", "args": ["--mcp"],
    }}}


def test_mcp_config_route_serves_connect_info(app_and_db):
    app, _ = app_and_db
    response = app.test_client().get("/api/system/mcp-config", headers={"X-Vireo-Token": TOKEN})
    assert response.status_code == 200
    assert response.get_json() == connect_info()
    data = response.get_json()
    assert {"command", "claude_code", "claude_desktop"} <= data.keys()
    assert data["claude_desktop"]["mcpServers"]["vireo"] == {
        "command": data["command"][0], "args": data["command"][1:],
    }
    assert data["codex"]["command"]
    assert tomllib.loads(data["codex"]["config_toml"])["mcp_servers"]["vireo"] == {
        "command": data["command"][0], "args": data["command"][1:],
    }


@pytest.mark.parametrize("frozen", [True, False])
@pytest.mark.parametrize("platform", ["darwin", "linux", "win32"])
def test_generated_snippets_quote_paths_and_preserve_argv(monkeypatch, frozen, platform):
    executable = (
        "C:\\My Photos & Birds\\O'Brien $`é\\vireo-server.exe" if platform == "win32"
        else '/My Photos & Birds/O\'Brien $`é/"vireo-server"'
    )
    monkeypatch.setattr(sys, "executable", executable)
    monkeypatch.setattr(sys, "platform", platform)
    monkeypatch.setattr(sys, "frozen", frozen, raising=False)
    monkeypatch.setattr(mcp_server, "__file__", "/Source Photos/O'Brien $`é/vireo/mcp_server.py")
    command = server_command()
    info = connect_info()
    assert command[0] == executable
    assert command[-1] == "--mcp"
    assert len(command) == (2 if frozen else 3)
    assert tomllib.loads(info["codex"]["config_toml"]) == {"mcp_servers": {"vireo": {
        "command": command[0], "args": command[1:],
    }}}
    assert info["claude_desktop"] == {"mcpServers": {"vireo": {
        "command": command[0], "args": command[1:],
    }}}
    for client, snippet in (("codex", info["codex"]["command"]), ("claude", info["claude_code"])):
        expected = [client, "mcp", "add", "vireo", "--", *command]
        if platform == "win32":
            # Single-quoted PowerShell arguments escape apostrophes by doubling them.
            import re
            assert snippet.startswith("& ")
            assert [arg.replace("''", "'") for arg in re.findall(r"'((?:[^']|'')*)'", snippet)] == expected
            assert info["shell"] == "PowerShell"
        else:
            assert shlex.split(snippet) == expected


@pytest.mark.skipif(sys.platform == "win32",
                    reason="real-process stdio session is covered on Linux/macOS")
def test_stdio_session_against_a_served_app(app_and_db, tmp_path):
    """Spawn ``python vireo/app.py --mcp`` the way Claude Code does and drive
    one session: initialize, list the tools, read status, write a flag."""
    from werkzeug.serving import make_server

    app, db = app_and_db
    pid = db.photos.list_page()[0]["id"]
    job_id = app._job_runner.start("import", lambda job: {
        "ok": False, "failed": 1, "errors": ["Permission denied /private/secret.jpg"],
    })
    transport = FlaskTransport(app)
    assert _finished(build_server(transport), job_id)["status"] == "failed"
    case = transport.post_json(f"/api/jobs/{job_id}/troubleshoot")
    assert app.test_client().get(f"/api/v1/troubleshooting/{case['case_id']}").status_code == 401
    http = make_server("127.0.0.1", 0, app, threaded=True)
    thread = threading.Thread(target=http.serve_forever, daemon=True)
    thread.start()
    home = tmp_path / "home"
    home.mkdir()
    env = {**os.environ, "HOME": str(home), "USERPROFILE": str(home),
           "VIREO_URL": f"http://127.0.0.1:{http.server_port}", "VIREO_TOKEN": TOKEN,
           "VIREO_DISABLE_STARTUP_BACKFILL_TIMERS": "1"}
    params = StdioServerParameters(command=sys.executable, args=[str(APP), "--mcp"], env=env)

    async def session_run():
        async with stdio_client(params) as (read, write):
            async with ClientSession(
                read, write,
                client_info=mcp_types.Implementation(name="vireo-test-client", version="1"),
            ) as session:
                init = await session.initialize()
                tools = await session.list_tools()
                status = await session.call_tool("vireo_status", {})
                context = await session.call_tool("get_error_context", {"case_id": case["case_id"]})
                assert not context.is_error
                guide = json.loads(context.content[0].text)["troubleshooting_guide"]
                skill = REPO / "skills" / "vireo-troubleshoot" / "SKILL.md"
                assert guide == skill.read_text(encoding="utf-8").split("---\n", 2)[2].strip()
                report = await session.call_tool("prepare_issue_report", {"case_id": case["case_id"]})
                assert not report.is_error
                draft = json.loads(report.content[0].text)
                assert "permission" in draft["body"] and "secret" not in draft["body"]
                health = await session.call_tool("get_system_health", {"case_id": case["case_id"]})
                assert not health.is_error
                assert "free_gib" in json.loads(health.content[0].text)
                flagged = await session.call_tool(
                    "set_flag", {"photo_ids": [pid], "flag": "rejected"},
                )
                return init, tools, status, flagged

    try:
        init, tools, status, flagged = anyio.run(session_run)
    finally:
        http.shutdown()
        thread.join(timeout=10)

    assert init.server_info.name == "vireo"
    assert "vireo_status" in {tool.name for tool in tools.tools}
    assert not status.is_error
    assert json.loads(status.content[0].text)["photo_count"] == 3
    assert not flagged.is_error
    written = json.loads(flagged.content[0].text)
    assert written == {"updated": 1, "flag": "rejected"}
    assert db.photos.get(pid)["flag"] == "rejected"


def test_mcp_flag_does_not_start_an_instance(tmp_path):
    """``--mcp`` with no Vireo to talk to must still start, answer the
    handshake, and exit when the client closes the pipe, leaving no
    runtime.json behind."""
    home = tmp_path / "home"
    home.mkdir()
    env = {**os.environ, "HOME": str(home), "USERPROFILE": str(home),
           "VIREO_URL": "http://127.0.0.1:9", "VIREO_TOKEN": "x"}
    params = StdioServerParameters(command=sys.executable, args=[str(APP), "--mcp"], env=env)

    async def session_run():
        async with stdio_client(params) as (read, write):
            async with ClientSession(read, write) as session:
                await session.initialize()
                return await session.call_tool("vireo_status", {})

    result = anyio.run(session_run)
    assert result.is_error
    assert NOT_RUNNING_MESSAGE in result.content[0].text
    assert not (home / ".vireo" / "runtime.json").exists()

def test_report_and_resolve_assignment_conflict_from_photo_details(mcp):
    server, db, _ = mcp
    kid = db.keywords.add('Mallard', is_species=True)
    keyword_tagging.tag_photo(db, 1, kid)
    db.commit()
    def decide(action):
        photo = call(server, "get_photo", photo_id=1)
        assignment = next(a for a in photo['species_assignments'] if a['keyword_id'] == kid)
        return call(server, "review_species_assignment", photo_id=1, keyword_id=kid,
                    observed_catalog_id=photo['review_catalog_id'], review_version=assignment['review_version'],
                    action=action, reviewer='Reviewer', reason='Reviewed frame', evidence_source='Native image')

    assert decide('report')['entry_id']
    assert call(server, "list_assignment_conflicts")['assignments'][0]['keyword_id'] == kid
    assert decide('remove')['entry_id']
    assert not call(server, "list_assignment_conflicts")['assignments']
    record, = call(server, "get_photo", photo_id=1)['assignment_reviews']
    assert record['resolution']['action'] == 'remove'


def test_preview_frame_repair_runs_only_the_unreviewed_scope(mcp, process_model):
    from vireo.tests.test_process_runs import _prediction
    server, db, _ = mcp
    first, second = sorted(db.photos.get_ids())[:2]
    _prediction(db, first, "rejected")
    preview = call(server, "preview_process", process_id=_process_id(server), photo_ids=[first, second],
                   reclassify=True, repair_frames={str(pid): "a" * 64 for pid in (first, second)})
    assert preview["repair_scope"]["excluded_photo_ids"] == [first]
    assert preview["photo_count"] == 1
    started = call(server, "start_process", token=preview["token"])
    job = call(server, "get_job", job_id=started["job_id"], wait_seconds=int(synchronization_timeout(20)))
    assert job["status"] == "completed", job
    params, = process_model
    assert params.skip_regroup and params.repair.frames == {str(second): "a" * 64}


def test_import_review_proposal_stays_blind_until_individual_review(mcp):
    import pipeline
    server, db, _ = mcp
    ids = [p["id"] for p in db.photos.list_page()]
    collection = db.collections.add_import("Batch", ids)
    db.commit()
    pipeline.save_results_raw({"encounters": [{"photo_ids": ids, "bursts": [ids]}]},
                              str(Path(db._db_path).parent), db.catalog_key)
    scope = {"expected_catalog_id": db.catalog_key, "run_key": "new-import"}
    call(server, "start_import_review", **scope, tasks=["species"], collection_ids=[collection])
    group, = call(server, "get_import_review_queue", **scope, task="species")["groups"]
    saved = call(server, "prepare_import_proposal", **scope, action="species", group_key=group["key"])
    assert saved["blind"] and "prediction" not in saved
    call(server, "report_import_review", **scope, task="species", activity="decide", photo_ids=ids,
         request_id="checked", expected_revision=0)
    result = call(server, "inspect_import_proposal", **scope, token=saved["token"])
    assert result["prediction"]["photos"] and not result["changes"]
    audit = call(server, "inspect_import_proposal", **scope, token=saved["token"],
                 photo_id=ids[0], result="ok", expected_revision=1)
    assert audit["revision"] == 2


def test_import_review_tools_count_agent_work_without_edits(mcp):
    server, db, _ = mcp
    ids = [p["id"] for p in db.photos.list_page()]
    collection = db.collections.add_import("Batch", ids)
    db.commit()
    scope = {"expected_catalog_id": db.catalog_key, "run_key": "import-3"}
    result = call(server, "start_import_review", **scope, tasks=["quality"], collection_ids=[collection])
    assert result["revision"] == 0
    receipt = call(server, "report_import_review", **scope, expected_revision=0, request_id="inspection",
                   task="quality", activity="defer", photo_ids=ids)
    assert receipt["revision"] == 1
    report = call(server, "get_import_review", **scope)
    assert report["overall"]["agent_per_1000"] == 1000
    assert report["by_task"]["quality"]["outcomes"]["deferred"] == len(ids)
    assert call(server, "get_import_review", expected_catalog_id=db.catalog_key)["runs"] == [report]
    page = call(server, "get_import_review_queue", **scope, task="quality", limit=1)
    assert page["counts"]["pending"] == len(ids)
    detail = call(server, "get_import_review_queue", **scope, task="quality", group_key=page["groups"][0]["key"])
    assert detail["evidence"]["frames"][0]["id"] in ids


def test_library_tools_require_an_explicit_source_and_revision(mcp):
    server, db, _ = mcp
    with db.transaction():
        saved = db.library.create("One", json.dumps({
            "version": 1, "source": {"kind": "library"}, "rules": [{"field": "photo_ids", "value": [2]}],
        }), 1)
    listing = call(server, "list_photo_views")
    assert listing["views"][0]["id"] == saved["id"]
    catalog = listing["catalog"]
    assert call(server, "list_library_folders") == {"catalog": catalog, "folders": []}
    assert call(server, "browse_photo_view", catalog=catalog, view_id=0)["total"] == 3
    ref = dict(catalog=catalog, view_id=saved["id"], revision=saved["revision"])
    result = call(server, "browse_photo_view", **ref)
    assert [p["id"] for p in result["photos"]] == [2]
    assert "changed" in call_error(server, "browse_photo_view", **{**ref, "revision": 3})
