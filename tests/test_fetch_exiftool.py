"""The vendored ExifTool copy follows the pin in scripts/fetch_exiftool.py."""

import io
import subprocess
import sys
import tarfile
import urllib.error
import zipfile
from pathlib import Path

import pytest

from scripts import fetch_exiftool


def _unix_archive(archive):
    root = f"Image-ExifTool-{fetch_exiftool.VERSION}"
    with tarfile.open(archive, "w:gz") as bundle:
        for name, body in (("exiftool", b"fresh"), ("README", b"readme"), ("lib/Image/ExifTool.pm", b"pm")):
            info = tarfile.TarInfo(f"{root}/{name}")
            info.size = len(body)
            bundle.addfile(info, io.BytesIO(body))


def _windows_archive(archive):
    root = f"exiftool-{fetch_exiftool.VERSION}_64"
    with zipfile.ZipFile(archive, "w") as bundle:
        bundle.writestr(f"{root}/exiftool(-k).exe", b"fresh")
        bundle.writestr(f"{root}/exiftool_files/exiftool.pl", b"pl")


PLATFORMS = {
    "darwin": ("exiftool", "lib", _unix_archive),
    "win32": ("exiftool.exe", "exiftool_files", _windows_archive),
}


@pytest.fixture
def downloads(monkeypatch):
    calls = []

    def download(url, archive, expected_sha256):
        calls.append(url)
        builder = _unix_archive if url == fetch_exiftool.UNIX_URL else _windows_archive
        builder(archive)

    monkeypatch.setattr(fetch_exiftool, "_download", download)
    return calls


@pytest.mark.parametrize("platform_name", sorted(PLATFORMS))
def test_a_copy_from_another_pin_is_replaced(tmp_path, downloads, platform_name):
    executable, support, _ = PLATFORMS[platform_name]
    destination = tmp_path / "exiftool"
    (destination / support).mkdir(parents=True)
    (destination / executable).write_bytes(b"stale")
    (destination / "VERSION.txt").write_text("ExifTool 13.59\nSource: old\nSHA-256: old\n", encoding="utf-8")

    fetch_exiftool.fetch(destination, platform_name)

    assert len(downloads) == 1
    assert (destination / executable).read_bytes() == b"fresh"
    assert (destination / "VERSION.txt").read_text(encoding="utf-8").startswith(
        f"ExifTool {fetch_exiftool.VERSION}\n"
    )


@pytest.mark.parametrize("platform_name", sorted(PLATFORMS))
def test_a_copy_without_a_version_record_is_replaced(tmp_path, downloads, platform_name):
    executable, support, _ = PLATFORMS[platform_name]
    destination = tmp_path / "exiftool"
    (destination / support).mkdir(parents=True)
    (destination / executable).write_bytes(b"stale")

    fetch_exiftool.fetch(destination, platform_name)

    assert len(downloads) == 1
    assert (destination / executable).read_bytes() == b"fresh"


@pytest.mark.parametrize("platform_name", sorted(PLATFORMS))
def test_the_pinned_copy_is_reused(tmp_path, downloads, platform_name):
    destination = tmp_path / "exiftool"
    fetch_exiftool.fetch(destination, platform_name)
    fetch_exiftool.fetch(destination, platform_name)

    assert len(downloads) == 1


def test_check_fetches_every_packaged_platform_and_keeps_nothing(tmp_path, downloads, monkeypatch):
    monkeypatch.setattr(fetch_exiftool.tempfile, "tempdir", str(tmp_path))

    assert fetch_exiftool.check() == []

    assert sorted(downloads) == sorted([fetch_exiftool.UNIX_URL, fetch_exiftool.WINDOWS_URL])
    assert list(tmp_path.iterdir()) == []


def test_check_names_the_platform_whose_archive_is_gone(downloads, monkeypatch):
    working = fetch_exiftool._download

    def download(url, archive, expected_sha256):
        if url == fetch_exiftool.WINDOWS_URL:
            raise urllib.error.HTTPError(url, 404, "Not Found", None, None)
        working(url, archive, expected_sha256)

    monkeypatch.setattr(fetch_exiftool, "_download", download)

    problems = fetch_exiftool.check()

    assert len(problems) == 1
    assert problems[0].startswith(f"Windows: {fetch_exiftool.WINDOWS_URL} failed:")
    assert "404" in problems[0]


def test_check_reports_an_archive_with_the_wrong_layout(monkeypatch):
    def download(url, archive, expected_sha256):
        if url == fetch_exiftool.UNIX_URL:
            tarfile.open(archive, "w:gz").close()
        else:
            zipfile.ZipFile(archive, "w").close()

    monkeypatch.setattr(fetch_exiftool, "_download", download)

    assert [problem.split(":")[0] for problem in fetch_exiftool.check()] == ["macOS", "Windows"]


@pytest.mark.parametrize("problems,status", [([], 0), (["Windows: gone"], 1)])
def test_the_check_command_fails_when_an_archive_cannot_be_used(monkeypatch, capsys, problems, status):
    monkeypatch.setattr(fetch_exiftool, "check", lambda: problems)

    assert fetch_exiftool._run_check() == status

    output = capsys.readouterr()
    if problems:
        assert "Windows: gone" in output.err
        assert f"ExifTool {fetch_exiftool.VERSION} cannot be fetched" in output.err
    else:
        assert fetch_exiftool.VERSION in output.out
        assert output.err == ""


def test_the_command_line_runs_the_check_only_when_asked():
    """`--check` must not fall through to the vendoring fetch."""
    script = Path(fetch_exiftool.__file__)
    result = subprocess.run(
        [sys.executable, "-c", (
            "import runpy, sys\n"
            "import urllib.request\n"
            "def refuse(*args, **kwargs): raise OSError('no network in this test')\n"
            "urllib.request.urlopen = refuse\n"
            f"sys.argv = [{str(script)!r}, '--check']\n"
            f"runpy.run_path({str(script)!r}, run_name='__main__')\n"
        )],
        capture_output=True, text=True, timeout=60,
    )

    assert result.returncode == 1
    assert "macOS:" in result.stderr and "Windows:" in result.stderr
    assert "no network in this test" in result.stderr
