"""Exercise the release reviewer with fake GitHub responses. Never submit a live decision."""
import hashlib
import io
import json
import shutil
import subprocess
import sys
import zipfile
from pathlib import Path

import pytest
import yaml

from scripts import release_photo_decision as review

SHA = "a" * 40
RUN = "actions/runs/123"
WORKFLOW = Path(__file__).resolve().parents[1] / ".github/workflows/build-release.yml"


@pytest.fixture
def responses(monkeypatch):
    platform = {"started_at": "2026-12-19T10:00:00Z", "completed_at": "2026-12-19T10:30:00Z",
                "conclusion": "success"}
    data = {
        RUN: {"workflow_id": 252441215, "path": ".github/workflows/build-release.yml",
              "head_repository": {"full_name": "jss367/vireo"}, "actor": {"login": "jss367"},
              "event": "push", "run_attempt": 2, "head_sha": SHA, "status": "waiting",
              "head_branch": "v0.83.1"},
        "commits/refs/tags/v0.83.1": {"sha": SHA},
        f"compare/{SHA}...main?per_page=1": {"merge_base_commit": {"sha": SHA}},
        f"{RUN}/jobs?per_page=100": {"jobs": [dict(platform, name=name) for name in review.BUILDS]},
        f"{RUN}/artifacts?per_page=100": {"artifacts": [
            {"id": 17, "name": f"photo-review-{SHA}-1", "expired": False,
             "workflow_run": {"head_sha": SHA}, "created_at": "2026-12-19T10:15:00Z"}
        ]},
        f"{RUN}/pending_deployments": [{"environment": {"name": "photo-review", "id": review.ENVIRONMENT},
                                       "current_user_can_approve": True}],
        "posts": [],
    }

    def api(path, body=None):
        if body is not None:
            data["posts"].append((path, body))
        return data[path]

    monkeypatch.setattr(review, "api", api)
    return data


@pytest.mark.parametrize("state", ["approved", "rejected"])
def test_only_reviewed_gallery_and_environment_on_partial_retry(responses, state):
    review.decide(123, 2, SHA, 17, state, "Visual findings")
    assert responses["posts"] == [(f"{RUN}/pending_deployments", {
        "environment_ids": [review.ENVIRONMENT],
        "state": state,
        "comment": f"Codex automated visual review of {SHA}, gallery 17. Visual findings",
    })]


@pytest.mark.parametrize("change", [
    "wrong branch", "untrusted commit", "wrong reviewer", "tag moved", "stale attempt", "failed build",
    "old artifact", "different gallery", "wrong workflow", "completed", "other environment", "missing review",
])
def test_refuse_unsafe_review(responses, change):
    run = responses[RUN]
    deployment = responses[f"{RUN}/pending_deployments"][0]
    artifact = responses[f"{RUN}/artifacts?per_page=100"]["artifacts"][0]
    if change == "wrong branch":
        run["head_branch"] = "main"
    elif change == "untrusted commit":
        responses[f"compare/{SHA}...main?per_page=1"]["merge_base_commit"]["sha"] = "b" * 40
    elif change == "wrong reviewer":
        deployment["current_user_can_approve"] = False
    elif change == "tag moved":
        responses["commits/refs/tags/v0.83.1"]["sha"] = "b" * 40
    elif change == "stale attempt":
        run["run_attempt"] = 3
    elif change == "failed build":
        responses[f"{RUN}/jobs?per_page=100"]["jobs"][0]["conclusion"] = "failure"
    elif change == "old artifact":
        artifact["created_at"] = "2026-12-19T09:59:59Z"
    elif change == "different gallery":
        artifact["id"] += 1
    elif change == "wrong workflow":
        run["workflow_id"] += 1
    elif change == "completed":
        run["status"] = "completed"
    elif change == "other environment":
        deployment["environment"]["id"] += 1
    with pytest.raises(ValueError):
        review.decide(123, 2, SHA, 17, "approved", "" if change == "missing review" else "Checked")
    assert not responses["posts"]


def test_corrupt_or_incomplete_gallery_never_ready(tmp_path, monkeypatch):
    archive = io.BytesIO()
    with zipfile.ZipFile(archive, "w") as z:
        z.writestr("../escaped.png", b"untrusted")
        z.writestr("index.html", b"untrusted")
        z.writestr("pair/browse.png", b"image")
    data = archive.getvalue()
    monkeypatch.setattr(review, "api", lambda path, binary: data)
    artifact = {"id": 17, "size_in_bytes": len(data), "digest": "invalid"}
    directory = tmp_path / "review"
    with pytest.raises(ValueError, match="digest"):
        review.fetch(artifact, directory)
    artifact["digest"] = "sha256:" + hashlib.sha256(data).hexdigest()
    with pytest.raises(ValueError, match="Missing"):
        review.fetch(artifact, directory)
    assert not (tmp_path / "escaped.png").exists()
    assert not (directory / "index.html").exists()


@pytest.mark.skipif(sys.platform == "win32" or not shutil.which("jq") or not shutil.which("bash"), reason="Linux workflow tools")
def test_review_request_sends_only_run_identifiers_and_requires_delivery():
    script = yaml.safe_load(WORKFLOW.read_text())["jobs"]["request-photo-review"]["steps"][0]["run"]
    # A shell function captures the exact curl request without a network call.
    mock = """curl() {
        while [[ "$1" != "--data" ]]; do shift; done
        echo "$2" >&2
        echo "$STATUS"
    }
    """
    for status in (202, 302, 500):
        env = {"REVIEW_WEBHOOK": "https://invalid.example", "STATUS": str(status),
               "GITHUB_RUN_ID": "123", "GITHUB_RUN_ATTEMPT": "2", "GITHUB_SHA": SHA,
               "GITHUB_REPOSITORY": review.REPO}
        result = subprocess.run(["bash", "-c", mock + script], env=env, capture_output=True, text=True, timeout=5)
        assert (result.returncode == 0) == (status == 202)
        assert json.loads(result.stderr.splitlines()[0]) == {
            "repository": review.REPO, "run_id": "123", "run_attempt": "2", "head_sha": SHA,
        }
