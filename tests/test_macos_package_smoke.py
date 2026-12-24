"""Negative controls for the packaged desktop test, runnable on any platform."""

import hashlib
import json
import subprocess
from pathlib import Path

import pytest
import yaml
from PIL import Image

from scripts import macos_package_smoke as smoke


def test_runtime_must_belong_to_the_isolated_desktop(tmp_path, monkeypatch):
    runtime = tmp_path / "runtime.json"
    database = tmp_path / "vireo.db"
    assert not smoke.check_runtime(runtime, 100)
    runtime.write_text(json.dumps({"pid": 101, "db_path": str(database)}))

    def group(pid):
        assert pid == 101
        raise ProcessLookupError

    # Restart can find the previous server's descriptor for a moment.
    monkeypatch.setattr(smoke.os, "getpgid", group, raising=False)
    assert not smoke.check_runtime(runtime, 100)
    monkeypatch.setattr(smoke.os, "getpgid", lambda pid: 100)
    assert smoke.check_runtime(runtime, 100)
    with pytest.raises(RuntimeError, match="outside the test session"):
        smoke.check_runtime(runtime, 999)
    runtime.write_text(json.dumps({"pid": 101, "db_path": str(tmp_path.parent / "vireo.db")}))
    with pytest.raises(RuntimeError, match="outside the test session"):
        smoke.check_runtime(runtime, 100)


def test_failed_install_detaches_read_only_disk_image(tmp_path, monkeypatch):
    commands = []

    def run(command, *, check):
        assert check
        commands.append(command)
        if command[0] == "ditto":
            raise subprocess.CalledProcessError(1, command)

    monkeypatch.setattr(smoke.subprocess, "run", run)
    with pytest.raises(subprocess.CalledProcessError):
        smoke.copy_package(tmp_path / "Installer.dmg", tmp_path)
    assert "-readonly" in commands[0]
    assert commands[-1] == ["hdiutil", "detach", tmp_path / "volume"]


def test_export_checks_pixels_format_dimensions_and_original(tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    original = source / smoke.PHOTO
    destination = tmp_path / "destination"
    destination.mkdir()
    output = destination / smoke.PHOTO
    photo = Image.new("RGB", smoke.SIZE, smoke.COLOR)
    photo.save(original)
    digest = hashlib.sha256(original.read_bytes()).digest()
    with pytest.raises(FileNotFoundError):
        smoke.verify_files(original, digest, destination)
    for image, fmt in [(photo, "PNG"), (Image.new("RGB", smoke.SIZE), "JPEG"), (photo.resize((32, 32)), "JPEG")]:
        image.save(output, fmt)
        with pytest.raises(RuntimeError, match="expected full-size JPEG"):
            smoke.verify_files(original, digest, destination)
    photo.save(output)
    smoke.verify_files(original, digest, destination)
    unexpected = source / "export.jpg"
    photo.save(unexpected)
    with pytest.raises(RuntimeError, match="source"):
        smoke.verify_files(original, digest, destination)
    unexpected.unlink()
    original.write_bytes(b"modified")
    with pytest.raises(RuntimeError, match="source"):
        smoke.verify_files(original, digest, destination)


def test_release_tests_the_same_mac_installer_before_review_and_publication():
    workflows = Path(__file__).resolve().parents[1] / ".github/workflows"
    jobs = yaml.safe_load((workflows / "build-release.yml").read_text())["jobs"]
    test = jobs["macos-package"]
    assert test["needs"] == "build"
    assert test["permissions"] == {"contents": "read"}
    assert test["with"]["artifact"] == "vireo-macos-arm64"
    for job in ("request-photo-review", "release"):
        assert "macos-package" in jobs[job]["needs"]
        assert "needs.macos-package.result == 'success'" in jobs[job]["if"]
    desktop = yaml.safe_load((workflows / Path(test["uses"]).name).read_text())["jobs"]["desktop"]
    download = next(s for s in desktop["steps"] if s.get("uses", "").startswith("actions/download-artifact@"))
    assert download["with"]["name"] == "${{ inputs.artifact }}"
    run = next(s for s in desktop["steps"] if "scripts/macos_package_smoke.py" in s.get("run", ""))
    assert "installers[0]" in run["run"]
    assert not run.get("continue-on-error") and not desktop.get("continue-on-error")
