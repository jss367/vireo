"""The optional Linux worker cannot make a required job disappear."""

import hashlib
import io
import json
import os
import shutil
import subprocess
import sys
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


def test_lint_does_not_claim_other_work():
    assert linux_result.result([status("lint")], PREFIX, MERGE, "webkit", None) == "unavailable"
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
    assert linux_result.result([new, status("lint"), old], PREFIX, MERGE, "unit", SELECTION) == "unavailable"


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
            assert "needs.changes.outputs.mode == 'subset'" in worker["if"]
            upload = next(step for step in jobs["changes"]["steps"] if step.get("id") == "upload")
            download = next(step for step in steps if "download-artifact" in step.get("uses", ""))
            assert upload["with"]["name"] == download["with"]["name"] == "test-selection"
            assert steps.index(download) < steps.index(worker)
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
    assert [(row["browser"], row["shard"]) for row in windows] == [("chromium", 1), ("chromium", 2)]
    assert not any("shard" in row for row in smoke["strategy"]["matrix"]["include"] if row not in windows)
    journeys = next(step for step in smoke["steps"] if step.get("id") == "journeys")
    photos = next(step for step in smoke["steps"] if step.get("id") == "photos")
    ports = next(step for step in smoke["steps"] if "netsh" in step.get("run", ""))
    assert ports["if"] == "runner.os == 'Windows' && steps.worker.outputs.status_id == ''"
    assert "netsh interface ipv4 set dynamicportrange tcp 16384 49152" in ports["run"]
    assert smoke["steps"].index(photos) < smoke["steps"].index(ports) < smoke["steps"].index(journeys)
    assert "PYTEST_ADDOPTS" not in photos.get("env", {})
    shard = "${{ matrix.shard && format('--shard {0}/2', matrix.shard) || '' }}"
    assert journeys["env"]["PYTEST_ADDOPTS"] == f"-n 2 {shard}"
    evidence = next(step for step in smoke["steps"] if step.get("name") == "Save browser failure evidence")
    assert "matrix.shard" in evidence["with"]["name"]
    assert journeys["run"] == "bash scripts/browser_smoke.sh ${{ matrix.browser }}"
    assert not journeys.get("continue-on-error")


@pytest.mark.skipif(not os.environ.get("CI") and not shutil.which("node"), reason="GitHub Script requires Node.js")
@pytest.mark.parametrize("case", ["success", "missing", "duplicate", "failure", "cancelled", "skipped-step"])
def test_windows_browser_result_requires_both_shards(case):
    jobs = yaml.safe_load((ROOT / ".github/workflows/test.yml").read_text())["jobs"]
    check = jobs["windows-browser-result"]
    assert check["name"] == "e2e-smoke (windows-latest, chromium)"
    assert check["needs"] == "e2e-smoke"
    assert check["permissions"] == {"actions": "read"}
    script = check["steps"][0]["with"]["script"]
    journeys = next(step for step in jobs["e2e-smoke"]["steps"] if step.get("id") == "journeys")
    results = [
        {"name": f"e2e-smoke (windows-latest, chromium, {i})", "conclusion": "success",
         "steps": [{"name": journeys["name"], "conclusion": "success"}]}
        for i in (1, 2)
    ]
    if case == "missing":
        results.pop()
    elif case == "duplicate":
        results.append(results[0])
    elif case == "skipped-step":
        results[0]["steps"][0]["conclusion"] = "skipped"
    elif case != "success":
        results[1]["conclusion"] = case
    harness = """
        const {jobs, script} = JSON.parse(require("node:fs").readFileSync(0, "utf8"));
        process.env.GITHUB_RUN_ATTEMPT = "2";
        const core = {setFailed: () => { process.exitCode = 1; }};
        const github = {request: async (route, params) => {
            if (!route.endsWith("/attempts/{attempt_number}/jobs") || params.run_id !== 42 || params.attempt_number !== 2)
                throw new Error("Wrong run or attempt");
            return {data: {jobs}};
        }};
        const AsyncFunction = (async () => {}).constructor;
        new AsyncFunction("core", "context", "github", script)(core, {runId: 42, repo: {}}, github)
          .catch(error => { console.error(error); process.exitCode = 2; });
    """
    completed = subprocess.run(
        ["node", "-e", harness], input=json.dumps({"jobs": results, "script": script}),
        capture_output=True, text=True, timeout=10,
    )
    assert completed.returncode == (0 if case == "success" else 1), completed.stderr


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
    assert steps.index(setup) < next(i for i, step in enumerate(steps) if step.get("id") == "worker")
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
    for shard in range(1, 5):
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
        ("99999", [status("routing", MERGE + " hosted") | {"id": 99999}], False),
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


def route(tasks):
    return status("routing", f"{MERGE} {tasks}") | {"created_at": "2026-01-01T00:00:00Z"}


def test_routing_can_only_extend_the_wait_for_assigned_work(monkeypatch):
    monkeypatch.setattr(linux_result.time, "time", lambda: 1767225600 + 10)
    plan = route(f"typecheck chromium webkit unit={SELECTION}")
    assert linux_result.result([plan], PREFIX, MERGE, "unit", SELECTION) == "waiting"
    assert linux_result.result([plan], PREFIX, MERGE, "unit", "d" * 64) == "hosted"
    assert linux_result.result([plan], PREFIX, MERGE, "webkit", None) == "waiting"
    assert linux_result.result([route("hosted"), plan], PREFIX, MERGE, "webkit", None) == "hosted"
    assert linux_result.result([route("typecheck"), plan], PREFIX, MERGE, "webkit", None) == "hosted"
    assert linux_result.result([plan], PREFIX, "b" * 40, "webkit", None) == "unavailable"
    assert linux_result.result([plan], "vireo-linux/42/3/", MERGE, "webkit", None) == "unavailable"
    for change in ({"state": "failure"}, {"creator": {"id": 1}}):
        assert linux_result.result([plan | change, plan], PREFIX, MERGE, "webkit", None) == "unavailable"

    # A late runner can use an existing receipt but cannot restart the deadline.
    monkeypatch.setattr(linux_result.time, "time", lambda: 1767225600 + 121)
    assert linux_result.result([plan], PREFIX, MERGE, "unit", SELECTION) == "hosted"
    assert linux_result.result([plan], PREFIX, MERGE, "webkit", None) == "waiting"
    passed = status("unit", f"{MERGE} {SELECTION}") | {"id": 77}
    assert linux_result.result([plan, passed], PREFIX, MERGE, "unit", SELECTION) == 77


@pytest.mark.parametrize("tasks", ["hosted", "typecheck chromium webkit", "unit=" + "d" * 64])
def test_unclaimed_unit_returns_without_sleeping(tmp_path, monkeypatch, tasks):
    monkeypatch.chdir(tmp_path)
    selection = Path(".test-impact/selected.txt")
    selection.parent.mkdir()
    selection.write_bytes(b"abc")
    for key, value in dict(HEAD_SHA="a" * 40, GITHUB_SHA=MERGE, GITHUB_RUN_ID="42",
                           GITHUB_RUN_ATTEMPT="2", GH_TOKEN="test").items():
        monkeypatch.setenv(key, value)
    statuses = [route(tasks), status("lint")]
    monkeypatch.setattr(linux_result.urllib.request, "urlopen",
                        lambda *a, **kw: io.BytesIO(json.dumps(statuses).encode()))
    monkeypatch.setattr(linux_result.time, "sleep", lambda _: pytest.fail("unexpected wait"))
    assert linux_result.wait_for_pass("unit") is None


def test_all_shards_use_the_planned_selection(tmp_path):
    jobs = yaml.safe_load((ROOT / ".github/workflows/test.yml").read_text())["jobs"]
    steps = jobs["unit"]["steps"]
    verify = next(step for step in steps if step.get("name") == "Verify test selection")
    assert verify["env"]["EXPECTED_DIGEST"] == "${{ needs.changes.outputs.digest }}"
    assert not verify.get("continue-on-error")
    assert steps.index(verify) < next(i for i, step in enumerate(steps) if step.get("id") == "worker")
    script = verify["run"].split("<<'PY'\n")[1].split("\nPY")[0]
    file = tmp_path / ".test-impact" / "selected.txt"
    file.parent.mkdir()
    for contents, success in ((b"abc", True), (b"abcd", False)):
        file.write_bytes(contents)
        proc = subprocess.run(
            [sys.executable, "-I", "-c", script], cwd=tmp_path,
            env=os.environ | {"EXPECTED_DIGEST": SELECTION}, timeout=10,
        )
        assert (proc.returncode == 0) == success


@pytest.mark.parametrize("count", [1, 2, 4])
def test_matrix_covers_every_shard_on_both_platforms(count):
    jobs = yaml.safe_load((ROOT / ".github/workflows/test.yml").read_text())["jobs"]
    changes = jobs["changes"]
    assert "steps.upload.outcome == 'success'" in changes["outputs"]["shards"]
    assert "|| '4'" in changes["outputs"]["shards"]
    assert "|| 'full'" in changes["outputs"]["mode"]
    unit = jobs["unit"]
    matrix = unit["strategy"]["matrix"]
    assert set(matrix["os"]) == {"windows-latest", "ubuntu-latest"}
    shards = str(list(range(1, count + 1))).replace(" ", "")
    if count < 4:
        assert f"needs.changes.outputs.shards == '{count}' && '{shards}'" in matrix["shard"]
    else:
        assert f"|| '{shards}'" in matrix["shard"]
    run = next(s for s in unit["steps"] if s.get("name") == "Run tests")
    assert run["env"]["SHARDS"] == "${{ needs.changes.outputs.shards }}"
    assert '--shard "${{ matrix.shard }}/$SHARDS"' in run["run"]
    assert "--selected-tests .test-impact/selected.txt" in run["run"]
