"""Release provenance must survive the frozen sidecar build."""

import json
import sys
import tomllib
from pathlib import Path
from types import SimpleNamespace

import pytest

from scripts import build_sidecar


@pytest.mark.parametrize("platform", ["Darwin", "Windows", "Linux"])
def test_sidecar_bundles_synchronized_release_manifest(monkeypatch, tmp_path, platform):
    """Inspect the actual build command without compiling or fetching vendors."""
    monkeypatch.setattr(sys, "argv", ["build_sidecar.py", "--ci"])
    monkeypatch.setattr(build_sidecar.platform, "system", lambda: platform)
    monkeypatch.setattr(build_sidecar, "get_target_triple", lambda: "test-target")
    monkeypatch.setattr(build_sidecar, "check_raw_decoder", lambda: None)
    monkeypatch.setitem(sys.modules, "vireo._native_detail", SimpleNamespace(Filters=lambda _: None))
    monkeypatch.setitem(sys.modules, "fetch_exiftool", SimpleNamespace(fetch=lambda _: tmp_path))
    stamp = tmp_path / "build-commit.txt"
    stamp.write_text("a" * 40 + "\n")
    monkeypatch.setattr(build_sidecar, "write_build_commit", lambda _: stamp)
    commands = []

    class BuildRequested(Exception):
        pass

    def capture(command, **kwargs):
        commands.append(command)
        raise BuildRequested

    monkeypatch.setattr(build_sidecar.subprocess, "run", capture)
    with pytest.raises(BuildRequested):
        build_sidecar.main()

    command, = commands
    assert ("--onedir" if platform == "Darwin" else "--onefile") in command
    separator = ";" if platform == "Windows" else ":"
    data = [command[i + 1] for i, arg in enumerate(command) if arg == "--add-data"]
    manifest, = [item for item in data if "pyproject.toml" in item]
    assert f"{stamp}{separator}." in data
    assert any(item.endswith(f"{separator}site_render/guide_assets") for item in data)
    source, destination = manifest.rsplit(separator, 1)
    assert destination == "."  # sys._MEIPASS, regardless of platform
    source = Path(source)
    skills = list((source.parent / "skills").glob("*/SKILL.md"))
    assert skills
    for skill in skills:
        assert f"{skill}{separator}skills/{skill.parent.name}" in data
    version = tomllib.loads(source.read_text())["project"]["version"]
    desktop = json.loads((source.parent / "src-tauri/tauri.conf.json").read_text())
    assert version == desktop["version"]


@pytest.mark.parametrize("worktree", [False, True])
def test_build_stamp_records_checkout_commit(tmp_path, worktree):
    """The stamp comes from the build checkout, independent of the caller's cwd."""
    import subprocess

    subprocess.run(["git", "init", str(tmp_path)], check=True, capture_output=True)
    subprocess.run(
        ["git", "-c", "user.name=Test", "-c", "user.email=test@example.com",
         "commit", "--allow-empty", "-m", "Build"],
        cwd=tmp_path, check=True, capture_output=True,
    )
    expected = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=tmp_path, text=True).strip()
    root = tmp_path
    if worktree:
        root = tmp_path / "linked-worktree"
        subprocess.run(["git", "worktree", "add", "--detach", str(root)], cwd=tmp_path,
                       check=True, capture_output=True)
    try:
        assert build_sidecar.write_build_commit(root).read_text().strip() == expected
    finally:
        if worktree:
            subprocess.run(["git", "worktree", "remove", "--force", str(root)], cwd=tmp_path,
                           check=True, capture_output=True)


def test_build_stamp_rejects_archive_inside_another_repository(tmp_path):
    import subprocess

    subprocess.run(["git", "init", str(tmp_path)], check=True, capture_output=True)
    subprocess.run(
        ["git", "-c", "user.name=Test", "-c", "user.email=test@example.com",
         "commit", "--allow-empty", "-m", "Unrelated parent"],
        cwd=tmp_path, check=True, capture_output=True,
    )
    archive = tmp_path / "unpacked-vireo"
    archive.mkdir()
    with pytest.raises(ValueError, match="root of their own Git checkout"):
        build_sidecar.write_build_commit(archive)
    assert not (archive / "build" / "build-commit.txt").exists()
