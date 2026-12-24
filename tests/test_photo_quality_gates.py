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
    assert set(request["needs"]) == {"full-e2e", "build", "macos-package"}
    assert request["if"] == publish["if"]
    assert request["permissions"] == {}
    assert request["steps"][0]["env"]["REVIEW_WEBHOOK"] == "${{ secrets.VIREO_PHOTO_REVIEW_WEBHOOK }}"
    assert set(publish["needs"]) == {"full-e2e", "build", "macos-package", "request-photo-review"}
    assert publish["environment"] == "photo-review"
    approval = publish["steps"][0]["with"]["script"]
    assert "review.state === 'approved'" in approval
    assert "env.name === 'photo-review'" in approval
    assert "core.setFailed" in approval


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
