"""Negative controls and wiring for the photographic release requirements."""

from pathlib import Path

import pytest
import yaml
from e2e.photo_quality import REFERENCES, compare
from PIL import Image, ImageEnhance, ImageOps

from scripts.photo_review import gallery

WORKFLOWS = Path(__file__).resolve().parents[1] / ".github/workflows"


@pytest.mark.parametrize("screen", [False, True])
def test_bad_renders_are_rejected(screen):
    reference = Image.open(REFERENCES / "z8-lossless.jpg")
    obscured = reference.copy()
    obscured.paste("black", (200, 200, 800, 600))
    for defect, image in {
        "dark working copy": ImageEnhance.Brightness(reference).enhance(0.33),
        "wrong colors": reference.convert("L"),
        "rotation": reference.transpose(Image.Transpose.ROTATE_180),
        "stretched": reference.resize((800, 800)),
        "wrong crop": ImageOps.fit(reference.crop((250, 120, 900, 700)), reference.size),
        "obscuring overlay": obscured,
        "missing content": Image.new("RGB", reference.size, "white"),
    }.items():
        with pytest.raises(AssertionError, match=defect):
            compare(reference, image, defect, screen=screen)


def test_gallery_fails_without_evidence(tmp_path):
    with pytest.raises(FileNotFoundError):
        gallery(tmp_path, "unreviewable")


def test_photo_checks_are_required_for_pr_and_release():
    jobs = yaml.safe_load((WORKFLOWS / "test.yml").read_text())["jobs"]
    assert "e2e-smoke" in jobs["test"]["needs"]
    smoke = next(step for step in jobs["e2e-smoke"]["steps"] if step.get("id") == "photos")
    assert "tests/e2e/test_photo_quality.py" in smoke["run"]
    assert not smoke.get("continue-on-error")

    jobs = yaml.safe_load((WORKFLOWS / "build-release.yml").read_text())["jobs"]
    steps = jobs["build"]["steps"]
    decoder = next(s for s in steps if s.get("uses") == "./.github/actions/build-raw-decoder")
    check = next(s for s in steps if s.get("id") == "photos")
    upload = next(s for s in steps if s.get("id") == "gallery")
    assert steps.index(decoder) < steps.index(check) < steps.index(upload)
    assert not check.get("continue-on-error")
    for path in ("tests/e2e/test_photo_quality.py", "tests/e2e/release_photos.py", "scripts/photo_review.py"):
        assert path in check["run"]
    assert upload["with"]["if-no-files-found"] == "error"
    publish = jobs["release"]
    request = jobs["request-photo-review"]
    assert set(request["needs"]) == {"full-tests", "full-e2e", "build", "macos-package"}
    assert request["if"] == publish["if"]
    assert request["permissions"] == {}
    assert request["steps"][0]["env"]["REVIEW_WEBHOOK"] == "${{ secrets.VIREO_PHOTO_REVIEW_WEBHOOK }}"
    assert set(publish["needs"]) == {"full-tests", "full-e2e", "build", "macos-package", "request-photo-review"}
    assert publish["environment"] == "photo-review"
    approval = publish["steps"][0]["with"]["script"]
    assert "review.state === 'approved'" in approval
    assert "env.name === 'photo-review'" in approval
    assert "core.setFailed" in approval


def test_release_requires_full_tests_on_the_release_commit():
    jobs = yaml.safe_load((WORKFLOWS / "build-release.yml").read_text())["jobs"]
    tests = jobs["full-tests"]
    assert tests["uses"] == "./.github/workflows/test-main.yml"
    assert "needs" not in tests
    assert tests["if"] == "startsWith(github.ref, 'refs/tags/v') || inputs.tag_name != ''"
    assert tests["secrets"] == {"HF_TOKEN": "${{ secrets.HF_TOKEN }}"}
    assert tests["with"]["skip_impact_map"] is True
    for name in ("request-photo-review", "release"):
        assert "full-tests" in jobs[name]["needs"]
        assert jobs[name]["if"].startswith("needs.full-tests.result == 'success' &&")

    workflow = yaml.safe_load((WORKFLOWS / "test-main.yml").read_text())
    call = workflow[True]["workflow_call"]  # PyYAML reads the key "on" as True.
    assert call["inputs"]["skip_impact_map"]["default"] is False
    assert "github.workflow" in workflow["concurrency"]["group"]
    jobs = workflow["jobs"]
    suites = {name: job for name, job in jobs.items() if name.startswith("full-suite-")}
    assert {job["runs-on"] for job in suites.values()} == {"ubuntu-latest", "macos-latest", "windows-latest"}
    for job in (*suites.values(), jobs["coverage"]):
        assert not job.get("continue-on-error")
        assert "if" not in job
        checkout = next(step for step in job["steps"] if step.get("uses", "").startswith("actions/checkout@"))
        assert "ref" not in checkout.get("with", {})
    for job in suites.values():
        run = next(step["run"] for step in job["steps"] if "pytest" in step.get("run", ""))
        assert "pytest tests/ vireo/tests/" in run
        shards = job.get("strategy", {}).get("matrix", {}).get("shard")
        if shards is None:
            assert "--shard" not in run
        else:
            assert shards == list(range(1, len(shards) + 1))
            assert f"--shard ${{{{ matrix.shard }}}}/{len(shards)} " in run
    map_step = next(step for step in jobs["coverage"]["steps"] if step.get("id") == "build-map")
    assert "!inputs.skip_impact_map" in map_step["if"]


def test_coverage_threshold_covers_every_linux_shard():
    """No shard is held to the threshold alone, and a missing one stops the check."""
    jobs = yaml.safe_load((WORKFLOWS / "test-main.yml").read_text())["jobs"]
    linux, coverage = jobs["full-suite-linux"], jobs["coverage"]
    assert "--cov-fail-under" not in str(linux)
    upload = next(step for step in linux["steps"] if "upload-artifact" in step.get("uses", ""))
    assert "if" not in upload  # A failed shard publishes nothing.
    assert upload["with"]["if-no-files-found"] == "error"
    assert coverage["needs"] == "full-suite-linux"
    download = next(step for step in coverage["steps"] if "download-artifact" in step.get("uses", ""))
    assert upload["with"]["name"] == download["with"]["pattern"].replace("*", "${{ matrix.shard }}")
    combine = next(step["run"] for step in coverage["steps"] if "coverage combine" in step.get("run", ""))
    assert f"{download['with']['path']}/*/.coverage" in combine
    assert "coverage report --show-missing --fail-under=90" in combine


def test_release_runs_the_whole_browser_suite_beside_the_builds():
    """Publishing waits for every shard, and the shards cover the suite."""
    jobs = yaml.safe_load((WORKFLOWS / "build-release.yml").read_text())["jobs"]
    assert "needs" not in jobs["build"]
    for name in ("request-photo-review", "release"):
        assert "full-e2e" in jobs[name]["needs"]
        assert "needs.full-e2e.result == 'success'" in jobs[name]["if"]

    suite = yaml.safe_load((WORKFLOWS / "e2e-full.yml").read_text())["jobs"]["full-e2e"]
    shards = suite["strategy"]["matrix"]["shard"]
    run = next(step["run"] for step in suite["steps"] if "pytest" in step.get("run", ""))
    assert shards == list(range(1, len(shards) + 1))
    assert f"--shard ${{{{ matrix.shard }}}}/{len(shards)}" in run
    assert not suite.get("continue-on-error")
