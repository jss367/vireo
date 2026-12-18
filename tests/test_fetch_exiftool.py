"""The vendored ExifTool copy follows the pin in scripts/fetch_exiftool.py."""

import io
import tarfile
import zipfile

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
