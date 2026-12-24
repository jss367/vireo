"""The optional Linux worker cannot make a required job disappear."""

import hashlib
import io
import json
from pathlib import Path

import pytest
import yaml

from scripts import linux_result

ROOT = Path(__file__).resolve().parents[1]
PREFIX = "vireo-linux/42/2/"
MERGE = "c" * 40
SELECTION = hashlib.sha256(b"abc").hexdigest()


def status(task, description=MERGE):
    return {"creator": {"id": 3067731}, "state": "success", "context": PREFIX + task, "description": description}


@pytest.mark.parametrize(
    "change",
    [
        {"state": "pending"},
        {"state": "failure"},
        {"creator": {"id": 123}},
        {"context": "vireo-linux/42/1/webkit"},
        {"context": "vireo-linux/41/2/webkit"},
        {"context": PREFIX + "chromium"},
        {"description": "a" * 40},
    ],
)
def test_reject_foreign_failed_stale_or_unrelated_results(change):
    assert linux_result.result([status("webkit") | change], PREFIX, MERGE, "webkit", None) == "unavailable"


def test_lint_only_signals_availability():
    assert linux_result.result([status("lint")], PREFIX, MERGE, "webkit", None) == "waiting"
    assert linux_result.result([status("lint"), status("webkit")], PREFIX, MERGE, "webkit", None) == "passed"


@pytest.mark.parametrize(
    "change",
    [
        {"state": "pending"},
        {"state": "failure"},
        {"state": "error", "context": (PREFIX + "webkit").upper()},
        {"creator": {"id": 123}},
        {"description": "a" * 40},
    ],
)
def test_only_the_newest_status_for_a_context_can_pass(change):
    success = status("webkit")
    newer = success | change
    assert linux_result.result([newer, success], PREFIX, MERGE, "webkit", None) == "unavailable"
    assert linux_result.result([success, newer], PREFIX, MERGE, "webkit", None) == "passed"


def test_superseded_lint_pass_does_not_make_other_jobs_wait():
    statuses = [status("lint") | {"state": "failure"}, status("lint")]
    assert linux_result.result(statuses, PREFIX, MERGE, "webkit", None) == "unavailable"


def test_new_selection_replaces_old_unit_pass_even_when_lint_passed():
    old = status("unit", MERGE + " " + SELECTION)
    new = status("unit", MERGE + " " + "d" * 64)
    assert linux_result.result([new, status("lint"), old], PREFIX, MERGE, "unit", SELECTION) == "waiting"


def test_selection_must_match_the_hosted_shard(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    selection = tmp_path / ".test-impact" / "selected.txt"
    selection.parent.mkdir()
    selection.write_bytes(b"abc")
    for name, value in {
        "HEAD_SHA": "a" * 40, "GITHUB_SHA": MERGE, "GITHUB_RUN_ID": "42", "GITHUB_RUN_ATTEMPT": "2", "GH_TOKEN": "test"
    }.items():
        monkeypatch.setenv(name, value)

    def read(request, timeout):
        assert "/commits/" + "a" * 40 + "/statuses" in request.full_url
        assert timeout == 5
        return io.BytesIO(json.dumps([status("unit", MERGE + " " + SELECTION)]).encode())

    monkeypatch.setattr(linux_result.urllib.request, "urlopen", read)
    assert linux_result.passed("unit")
    selection.write_bytes(b"abcd")
    clock = iter([0, 1, 31])
    monkeypatch.setattr(linux_result.time, "monotonic", lambda: next(clock))
    assert not linux_result.passed("unit")


def test_only_matching_linux_checks_can_replace_hosted_work():
    jobs = yaml.safe_load((ROOT / ".github/workflows/test.yml").read_text())["jobs"]
    for job in ("unit", "typecheck", "lint", "e2e-smoke"):
        steps = jobs[job]["steps"]
        worker = next(step for step in steps if step.get("id") == "worker")
        assert "runner.os == 'Linux'" in worker["if"]
        assert "needs.changes.outputs.local == 'true'" in worker["if"]
        assert "scripts/linux_result.py" in worker["run"]
        assert job in jobs["test"]["needs"]
        if job == "unit":
            assert "steps.select.outputs.mode == 'subset'" in worker["if"]
            upload = next(step for step in steps if step.get("name") == "Upload test selection")
            assert steps.index(upload) < steps.index(worker)
        for step in steps[steps.index(worker) + 1:]:
            if job == "unit" and step.get("name") not in ("Install Vireo for hosted Linux tests", "Run tests"):
                continue
            if step.get("name") == "Save photo regression evidence":
                continue
            assert "steps.worker.outputs.passed != 'true'" in step["if"]


def test_webkit_runs_on_linux_for_prs_and_macos_before_publication():
    workflows = ROOT / ".github/workflows"
    jobs = yaml.safe_load((workflows / "test.yml").read_text())["jobs"]
    browsers = jobs["e2e-smoke"]["strategy"]["matrix"]["include"]
    assert {(item["os"], item["browser"]) for item in browsers} == {
        ("ubuntu-latest", "webkit"), ("ubuntu-latest", "chromium"), ("windows-latest", "chromium")
    }
    release = yaml.safe_load((workflows / "build-release.yml").read_text())["jobs"]
    assert release["full-e2e"]["uses"] == "./.github/workflows/e2e-full.yml"
    mac = yaml.safe_load((workflows / "e2e-full.yml").read_text())["jobs"]["macos-webkit"]
    assert mac["runs-on"] == "macos-latest"
    assert mac["if"] == "github.event_name != 'schedule'"
    assert any("bash scripts/browser_smoke.sh webkit" in step.get("run", "") for step in mac["steps"])
    assert any("test_photo_quality.py --browser webkit" in step.get("run", "") for step in mac["steps"])


def test_linux_defers_only_the_package_install_until_after_selection():
    action = yaml.safe_load((ROOT / ".github/actions/setup-python-tests/action.yml").read_text())
    assert action["inputs"]["defer-package"]["default"] == "false"
    install = action["runs"]["steps"][-1]
    assert install["if"] == "inputs.defer-package != 'true'"
    steps = yaml.safe_load((ROOT / ".github/workflows/test.yml").read_text())["jobs"]["unit"]["steps"]
    setup = next(step for step in steps if step.get("uses") == "./.github/actions/setup-python-tests")
    assert steps.index(setup) < next(i for i, step in enumerate(steps) if step.get("id") == "select")
    fallback = next(step for step in steps if step.get("name") == "Install Vireo for hosted Linux tests")
    assert fallback["run"] == install["run"]
    assert setup["with"]["defer-package"][4:-3] in fallback["if"]
