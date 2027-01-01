"""Negative controls for the packaged desktop test, runnable on any platform."""

import hashlib
import json
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml
from PIL import Image

from scripts import macos_package_smoke as smoke


@pytest.mark.skipif(sys.platform == "win32", reason="The macOS test editor uses /bin/sh")
def test_editor_probe_records_every_path_without_modifying_files(tmp_path):
    home = tmp_path / "Test profile"
    settings = home / "Library/Application Support/Vireo/config.json"
    settings.parent.mkdir(parents=True)
    settings.write_text(json.dumps({"setup_complete": True}))
    receipt = smoke.configure_test_editor(home)
    config = json.loads(settings.read_text())
    assert config["setup_complete"] is True
    editor, = config["external_editors"]
    assert Path(editor["path"]).parent == home
    photos = [tmp_path / "one photo.jpg", tmp_path / "another.jpg"]
    for photo in photos:
        photo.write_bytes(b"original")
    subprocess.run([editor["path"], *photos], check=True)
    assert receipt.read_bytes().split(b"\0") == [*(bytes(p) for p in photos), b""]
    assert all(p.read_bytes() == b"original" for p in photos)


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


def test_edited_export_requires_saved_rotation_and_rating(tmp_path):
    source = tmp_path / "library"
    source.mkdir()
    original = source / smoke.PHOTO
    image = Image.new("RGB", smoke.SIZE, smoke.COLOR)
    image.save(original)
    digest = hashlib.sha256(original.read_bytes()).digest()

    def check(size, rating):
        xmp = f'<x xmlns:xmp="http://ns.adobe.com/xap/1.0/"><xmp:Rating>{rating}</xmp:Rating></x>'.encode()
        Image.new("RGB", size, smoke.COLOR).save(tmp_path / smoke.PHOTO, xmp=xmp)
        smoke.verify_files(original, digest, tmp_path, edited=True)

    with pytest.raises(RuntimeError, match="full-size"):
        check(smoke.SIZE, 4)
    with pytest.raises(RuntimeError, match="rating"):
        check(smoke.SIZE[::-1], 2)
    check(smoke.SIZE[::-1], 4)


def test_only_the_known_webkit_layout_warning_is_nonfatal(tmp_path, capsys):
    (tmp_path / "desktop.log").write_text(
        "Uncaught error: ResizeObserver loop completed with undelivered notifications. (http://localhost/)\n"
        f"Uncaught error: ResizeObserver failed at {tmp_path}\n"
        "Unhandled promise rejection: Load failed\n"
    )
    assert list(smoke.webview_errors(tmp_path, tmp_path)) == [
        "Uncaught error: ResizeObserver failed at <test>",
        "Unhandled promise rejection: Load failed",
    ]
    assert "undelivered notifications" in capsys.readouterr().err


def test_first_run_waits_for_the_page_script_before_leaving_welcome(monkeypatch):
    steps = []
    monkeypatch.setitem(sys.modules, "macos_accessibility", SimpleNamespace(
        attr=None, descendants=None, press=lambda item: steps.append(("press", item))))

    def control(name, timeout=15):
        steps.append(("ready", name))
        return name

    def wait(description, probe, **kwargs):
        raise TimeoutError(description)

    with pytest.raises(TimeoutError, match="empty library"):
        smoke.import_and_flag(SimpleNamespace(control=control, wait=wait), None)
    assert steps == [("ready", "downloadBtn"), ("ready", "skipLink"), ("press", "skipLink")]


def test_nightly_audit_uses_a_published_dmg_and_is_opt_in_for_manual_runs():
    path = Path(__file__).resolve().parents[1] / ".github/workflows/macos-package.yml"
    workflow = yaml.safe_load(path.read_text())
    events = workflow[True]  # PyYAML reads "on" as a boolean.
    assert events["schedule"]
    assert not events["workflow_dispatch"]["inputs"]["audit"]["default"]
    assert "audit" not in events["workflow_call"]["inputs"]
    steps = workflow["jobs"]["desktop"]["steps"]
    published = next(s for s in steps if "gh release download" in s.get("run", ""))
    assert "schedule" in published["if"] and "inputs.artifact == ''" in published["if"]
    assert "gh release list --exclude-drafts" in published["run"]
    test = next(s for s in steps if "scripts/macos_package_smoke.py" in s.get("run", ""))
    assert test["env"]["VIREO_RUNNER_ENVIRONMENT"] == "${{ runner.environment }}"
    assert "github.event_name == 'schedule'" in test["env"]["RUN_AUDIT"]
    assert "RUN_AUDIT" in test["run"] and "--audit" in test["run"]
