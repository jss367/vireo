"""The optional Linux worker cannot make a required job disappear."""

import hashlib
import io
import json
import shutil
import subprocess
from pathlib import Path

import pytest
import yaml

from scripts import linux_result

ROOT = Path(__file__).resolve().parents[1]
PREFIX = "vireo-linux/42/2/"
MERGE = "c" * 40
SELECTION = hashlib.sha256(b"abc").hexdigest()


def status(task, description=MERGE):
    return {"id": 12345, "creator": {"id": 3067731}, "state": "success", "context": PREFIX + task, "description": description}


@pytest.mark.parametrize(
    "change",
    [
        {"id": None},
        {"id": True},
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
    assert linux_result.result([status("lint"), status("webkit")], PREFIX, MERGE, "webkit", None) == 12345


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
    assert linux_result.result([success, newer], PREFIX, MERGE, "webkit", None) == 12345


def test_superseded_lint_pass_does_not_make_other_jobs_wait():
    statuses = [status("lint") | {"state": "failure"}, status("lint")]
    assert linux_result.result(statuses, PREFIX, MERGE, "webkit", None) == "unavailable"


def test_new_selection_replaces_old_unit_pass_even_when_lint_passed():
    old = status("unit", MERGE + " " + SELECTION)
    new = status("unit", MERGE + " " + "d" * 64)
    assert linux_result.result([new, status("lint"), old], PREFIX, MERGE, "unit", SELECTION) == "waiting"


@pytest.fixture
def unit_selection(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    selection = tmp_path / ".test-impact" / "selected.txt"
    selection.parent.mkdir()
    for name, value in {
        "HEAD_SHA": "a" * 40, "GITHUB_SHA": MERGE, "GITHUB_RUN_ID": "42", "GITHUB_RUN_ATTEMPT": "2", "GH_TOKEN": "test"
    }.items():
        monkeypatch.setenv(name, value)
    return selection


@pytest.mark.parametrize("size", [3, 256 * 1024])
def test_selection_must_match_the_hosted_shard(unit_selection, monkeypatch, size):
    contents = b"a" * size
    unit_selection.write_bytes(contents)
    digest = hashlib.sha256(contents).hexdigest()

    def read(request, timeout):
        assert "/commits/" + "a" * 40 + "/statuses" in request.full_url
        assert timeout == 5
        return io.BytesIO(json.dumps([status("unit", MERGE + " " + digest)]).encode())

    monkeypatch.setattr(linux_result.urllib.request, "urlopen", read)
    assert linux_result.wait_for_pass("unit") == 12345
    unit_selection.write_bytes(b"b" * size)
    clock = iter([0, 1, 31])
    monkeypatch.setattr(linux_result.time, "monotonic", lambda: next(clock))
    assert linux_result.wait_for_pass("unit") is None


def test_oversized_selection_runs_hosted_without_polling(unit_selection, monkeypatch, capsys):
    unit_selection.write_bytes(b"a" * (256 * 1024 + 1))

    def unexpected(*args, **kwargs):
        pytest.fail("A selection too large for the worker should never poll or sleep")

    monkeypatch.setattr(linux_result.urllib.request, "urlopen", unexpected)
    monkeypatch.setattr(linux_result.time, "sleep", unexpected)
    assert linux_result.wait_for_pass("unit") is None
    assert "256 KiB" in capsys.readouterr().out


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
            assert "steps.worker.outputs.status_id == ''" in step["if"]


def test_hosted_browser_journeys_use_two_workers_after_serial_photo_checks():
    jobs = yaml.safe_load((ROOT / ".github/workflows/test.yml").read_text())["jobs"]
    smoke = jobs["e2e-smoke"]
    windows = [row for row in smoke["strategy"]["matrix"]["include"] if row["os"] == "windows-latest"]
    assert [row["browser"] for row in windows] == ["chromium"]
    journeys = next(step for step in smoke["steps"] if step.get("id") == "journeys")
    photos = next(step for step in smoke["steps"] if step.get("id") == "photos")
    assert smoke["steps"].index(photos) < smoke["steps"].index(journeys)
    assert "PYTEST_ADDOPTS" not in photos.get("env", {})
    assert journeys["env"]["PYTEST_ADDOPTS"] == "-n 2"
    assert journeys["run"] == "bash scripts/browser_smoke.sh ${{ matrix.browser }}"
    assert not journeys.get("continue-on-error")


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


def test_gate_receives_each_linux_matrix_decision():
    jobs = yaml.safe_load((ROOT / ".github/workflows/test.yml").read_text())["jobs"]
    confirm = jobs["test"]["steps"][-1]
    assert not confirm.get("continue-on-error")
    ids = confirm["env"]["ACCEPTED_STATUS_IDS"]
    for name in ("unit", "lint", "typecheck", "e2e-smoke"):
        outputs = jobs[name]["outputs"]
        for key, expression in outputs.items():
            assert "steps.worker.outputs.status_id" in expression
            assert f"needs.{name}.outputs.{key}" in ids
    for shard in jobs["unit"]["strategy"]["matrix"]["shard"]:
        assert f"matrix.shard == {shard}" in jobs["unit"]["outputs"][f"worker_{shard}"]
    for engine in ("chromium", "webkit"):
        assert f"matrix.browser == '{engine}'" in jobs["e2e-smoke"]["outputs"][engine]


@pytest.mark.skipif(not shutil.which("node"), reason="GitHub Script requires Node.js")
@pytest.mark.parametrize(
    "accepted,updates,valid",
    [
        ("   ", [], True),
        ("12345 12345 67890", [], True),
        ("12345 67890", [status("lint") | {"state": "failure"}], True),
        ("12345 67890", [status("unit") | {"id": 100, "state": "failure"}], False),
        ("12345", [status("unit") | {"id": 101, "state": "pending", "context": PREFIX + "UNIT"}], False),
        ("67890", [status("webkit") | {"id": 102}], False),
        ("12345 99999", [], False),
    ],
)
def test_gate_rechecks_only_accepted_status_ids(accepted, updates, valid):
    jobs = yaml.safe_load((ROOT / ".github/workflows/test.yml").read_text())["jobs"]
    script = jobs["test"]["steps"][-1]["with"]["script"]
    statuses = updates + [status("unit", MERGE + " " + SELECTION), status("webkit") | {"id": 67890}]
    harness = """
        const { accepted, statuses, script } = JSON.parse(require("node:fs").readFileSync(0, "utf8"));
        process.env.ACCEPTED_STATUS_IDS = accepted;
        const core = { setFailed: message => { console.log(message); process.exitCode = 1; } };
        const context = { repo: {}, payload: { pull_request: { head: { sha: "head" } } } };
        const github = { rest: { repos: { listCommitStatusesForRef: async ({ref}) => {
            if (ref !== "head" || !accepted.trim()) throw new Error("Unexpected API request");
            return { data: statuses };
        } } } };
        const AsyncFunction = (async () => {}).constructor;
        new AsyncFunction("core", "context", "github", script)(core, context, github)
          .catch(error => { console.error(error); process.exitCode = 2; });
    """
    completed = subprocess.run(
        ["node", "-e", harness],
        input=json.dumps({"accepted": accepted, "statuses": statuses, "script": script}),
        capture_output=True, text=True, timeout=10,
    )
    assert completed.returncode == (0 if valid else 1), completed.stdout + completed.stderr
