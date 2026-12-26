"""Keep frontend validation unconditional and enforce failures at the PR gate."""

import itertools
import os
import re
import subprocess
import sys
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]


@pytest.mark.parametrize("workflow", ["test.yml", "test-main.yml"])
def test_frontend_checks_run_on_every_workflow_run(workflow):
    jobs = yaml.safe_load((ROOT / ".github/workflows" / workflow).read_text())["jobs"]
    frontend = jobs["frontend"]
    assert "if" not in frontend
    assert "needs" not in frontend
    commands = [step.get("run") for step in frontend["steps"]]
    assert commands.index("npm ci") < commands.index("npm run check:frontend")


FILTERS = {
    "unit": "python",
    "lint": "python",
    "typecheck": "python",
    "e2e-smoke": "python",
    "performance": "python",
    "rust": "build",
    "native-detail": "native",
}


@pytest.fixture(scope="module")
def pr_jobs():
    return yaml.safe_load((ROOT / ".github/workflows/test.yml").read_text())["jobs"]


def test_unneeded_jobs_are_skipped_before_runner_allocation(pr_jobs):
    for job, flag in {**FILTERS, "website": "website"}.items():
        assert pr_jobs[job]["needs"] == "changes"
        assert pr_jobs[job]["if"] == f"needs.changes.outputs.{flag} == 'true'"
        assert flag in pr_jobs["changes"]["outputs"]
    assert set(pr_jobs["test"]["needs"]) == {"changes", "frontend", *FILTERS}
    assert pr_jobs["test"]["if"] == "always()"


def test_windows_shards_share_one_verified_timing_snapshot(pr_jobs):
    main = yaml.safe_load((ROOT / ".github/workflows/test-main.yml").read_text())["jobs"]["full-suite"]
    record = next(step for step in main["steps"] if "--record-test-times" in step.get("run", ""))
    save = next(step for step in main["steps"] if step.get("name") == "Save Windows test times")
    assert main["steps"].index(record) < main["steps"].index(save)
    assert "runner.os == 'Windows'" in record["run"] and "runner.os == 'Windows'" in save["if"]
    assert "github.ref == 'refs/heads/main'" in save["if"]

    changes = pr_jobs["changes"]
    lookup = next(step for step in changes["steps"] if step.get("id") == "times")
    assert lookup["with"]["lookup-only"] is True
    assert save["with"]["key"].startswith(lookup["with"]["restore-keys"])
    assert changes["outputs"]["windows_times"] == "${{ steps.times.outputs.cache-matched-key }}"
    steps = pr_jobs["unit"]["steps"]
    restore = next(step for step in steps if step.get("id") == "timings")
    verify = next(step for step in steps if step.get("name") == "Verify Windows test times")
    run = next(step for step in steps if step.get("name") == "Run tests")
    assert steps.index(restore) < steps.index(verify) < steps.index(run)
    assert restore["with"]["key"] == "${{ needs.changes.outputs.windows_times }}"
    assert restore["with"]["fail-on-cache-miss"] is True and "restore-keys" not in restore["with"]
    assert "steps.timings.outputs.cache-hit != 'true'" in verify["if"]
    assert restore["if"] in run["run"] and restore["if"] in verify["if"]
    path = save["with"]["path"]
    for step in (save, lookup, restore):
        assert step["with"]["path"] == path and step["with"]["enableCrossOsArchive"] is True
    assert f"hashFiles('{path}')" in save["with"]["key"] and f"hashFiles('{path}')" in verify["if"]
    assert f"--record-test-times {path}" in record["run"] and f"--shard-times {path}" in run["run"]


@pytest.fixture
def run_gate(pr_jobs):
    if sys.platform == "win32":
        pytest.skip("The PR aggregation gate runs Bash on Linux")
    step = pr_jobs["test"]["steps"][0]

    def run(flags, **overrides):
        outputs = dict.fromkeys(FILTERS.values(), "true") | flags
        results = {"changes": "success", "frontend": "success"}
        for job, flag in FILTERS.items():
            results[job] = "success" if outputs[flag] == "true" else "skipped"
        results.update(overrides)
        script = re.sub(
            r"\$\{\{ needs\.([\w-]+)\.result \}\}",
            lambda match: results[match[1]],
            step["run"],
        )
        env = os.environ.copy()
        for name, expression in step["env"].items():
            match = re.fullmatch(r"\$\{\{ needs\.changes\.outputs\.(\w+) \}\}", expression)
            assert match
            env[name] = outputs[match[1]]
        return subprocess.run(["bash", "-ec", script], capture_output=True, text=True, timeout=10, env=env)

    return run


@pytest.mark.parametrize("flags", list(itertools.product(["true", "false"], repeat=3)))
def test_gate_accepts_only_the_selected_jobs_running(run_gate, flags):
    result = run_gate(dict(zip(("python", "build", "native"), flags, strict=True)))
    assert result.returncode == 0, result.stdout + result.stderr


@pytest.mark.parametrize("job", ["changes", "frontend", *FILTERS])
@pytest.mark.parametrize("outcome", ["failure", "cancelled", "skipped", "abandoned"])
def test_gate_rejects_missing_or_failed_required_checks(run_gate, job, outcome):
    assert run_gate({}, **{job: outcome}).returncode == 1


@pytest.mark.parametrize("flag", ["python", "build", "native"])
def test_gate_requires_an_explicit_false_to_accept_skips(run_gate, flag):
    assert run_gate({flag: ""}).returncode == 1
    assert run_gate({flag: "unknown"}).returncode == 1
    job = next(job for job, field in FILTERS.items() if field == flag)
    assert run_gate({flag: "false"}, **{job: "failure"}).returncode == 1
