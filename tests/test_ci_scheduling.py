"""Keep PR scheduling independent of runner availability and other PRs."""

from pathlib import Path

import pytest
import yaml

GITHUB = Path(__file__).resolve().parents[1] / ".github"
SETUP = "./.github/actions/setup-ci-python"


@pytest.fixture(scope="module")
def workflow():
    return yaml.safe_load((GITHUB / "workflows/test.yml").read_text())


def test_worker_request_follows_selection_and_uses_the_same_merge_as_lint(workflow):
    jobs = workflow["jobs"]
    changes = jobs["changes"]["steps"]
    upload = next(step for step in changes if step.get("id") == "upload")
    request = next(step for step in changes if step.get("name") == "Request Linux checks at ${{ github.sha }}")
    assert changes.index(upload) < changes.index(request)
    assert request["if"] == "steps.filter.outputs.local == 'true'"
    fallback = next(step for step in jobs["lint"]["steps"] if step.get("id") == "worker")
    assert fallback["name"] == "Check for a matching Linux result at ${{ github.sha }}"


def test_only_four_shard_plans_share_slots_across_prs(workflow):
    unit = workflow["jobs"]["unit"]
    assert unit["concurrency"] == {
        "group": "pr-unit-${{ matrix.os }}-${{ matrix.shard }}-${{ needs.changes.outputs.shards == '4' && (matrix.os == 'windows-latest' && needs.changes.outputs.windows_queue || needs.changes.outputs.large_queue || 'large') || github.run_id }}",
        "queue": "max",
    }
    for queue in ("large_queue", "windows_queue"):
        assert workflow["jobs"]["changes"]["outputs"][queue] == "${{ steps.filter.outputs." + queue + " }}"
    assert workflow["concurrency"]["cancel-in-progress"] is True
    assert "github.event.pull_request.number" in workflow["concurrency"]["group"]
    assert "concurrency" not in workflow["jobs"]["test"]


def test_cache_is_seeded_only_by_main_and_install_targets_setup_python():
    steps = yaml.safe_load((GITHUB / "actions/setup-ci-python/action.yml").read_text())["runs"]["steps"]
    python, uv, target = steps
    assert python["uses"].startswith("actions/setup-python@")
    assert uv["uses"].startswith("astral-sh/setup-uv@")
    assert uv["with"]["enable-cache"] is True
    assert uv["with"]["save-cache"] == "${{ github.event_name == 'push' && github.ref == 'refs/heads/main' }}"
    assert uv["with"]["cache-dependency-glob"] == "uv.lock"
    assert target["env"]["PYTHON_PATH"] == "${{ steps." + python["id"] + ".outputs.python-path }}"
    assert "UV_PYTHON=$PYTHON_PATH" in target["run"]


def test_model_download_precedes_editable_install_and_ignores_cached_packages():
    steps = yaml.safe_load((GITHUB / "actions/setup-python-tests/action.yml").read_text())["runs"]["steps"]
    assert steps[0]["uses"] == SETUP
    download = next(step for step in steps if "HF_TOKEN" in step.get("env", {}))
    before = "\n".join(step.get("run", "") for step in steps[:steps.index(download)])
    assert 'cd "$RUNNER_TEMP"' in before
    assert "uv pip install --no-config --no-cache" in before
    assert " -e " not in before
    assert download["env"]["PYTHONSAFEPATH"] == "1"
    assert steps[-1]["run"] == "bash scripts/install_locked.sh dev"


@pytest.mark.parametrize("job", ["e2e-smoke", "native-detail", "typecheck", "performance"])
def test_hosted_installs_use_the_shared_setup(workflow, job):
    steps = workflow["jobs"][job]["steps"]
    setup = next(step for step in steps if step.get("uses") == SETUP)
    install = next(step for step in steps if any(
        command in step.get("run", "") for command in ("uv pip install --no-config", "scripts/install_locked.sh")
    ))
    assert steps.index(setup) < steps.index(install)
    assert setup.get("if") == install.get("if")


def test_releases_ship_the_locked_versions_their_tests_used():
    """An unlocked install picks up whatever was published before the build."""
    def runs(path):
        jobs = yaml.safe_load((GITHUB / path).read_text())["jobs"]
        return [step.get("run", "") for job in jobs.values() for step in job.get("steps", [])]

    build = runs("workflows/build-release.yml")
    assert "bash scripts/install_locked.sh dev build" in build
    browser = [run for run in runs("workflows/e2e-full.yml") if "playwright install" in run]
    assert browser and all("bash scripts/install_locked.sh dev" in run for run in browser)
    assert not [run for run in build + browser if "pip install -e" in run]
