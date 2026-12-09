#!/usr/bin/env python3
"""Temporary rawpy wheel for Nikon HE/HE*: build, install, or --check.

Remove this builder once a published rawpy wheel includes LibRaw 202611.
See docs/nikon-high-efficiency.md for prerequisites and the removal checklist.
"""

import argparse
import json
import os
import platform
import shutil
import subprocess
import sys
import tarfile
import tempfile
from pathlib import Path

RAWPY_COMMIT = "2705f5b223c162c3cbc48474fe1a01c3cf09fa4f"  # v0.28.0
LIBRAW_COMMIT = "a9a14b1970d188c25dade81f8326ff00a6e33649"  # snapshot 202611 + upstream fixes
CMAKE_COMMIT = "6e26c9e73677dc04f9eb236a97c6a4dc225ba7e8"  # rawpy's CMake submodule
VCPKG_COMMIT = "9e593bb18ea69cc5095e012465dcd675a822ed0d"  # 2026.07.29
VERSION = "0.28.0+vireo.libraw202611"
LIBRAW_VERSION = (0, 23, 0)
REQUIRED_FLAGS = ("LCMS", "DNGLOSSYCODEC", "DNGDEFLATECODEC", "REDCINECODEC", "X3FTOOLS", "6BY9RPI")
# Source changes this builder makes to rawpy, recorded in the wheel's provenance.
PATCHES = ["open-file-releases-gil"]
# rawpy's POSIX open_file calls LibRaw with the GIL held. LibRaw opens the file
# and parses its header there, so one read from a network share that stopped
# answering blocks every Python thread until the filesystem times out.
# The Windows branch of the same method already releases the GIL.
OPEN_FILE_UPSTREAM = """        cdef wchar_t *wchars
        cdef Py_ssize_t wchars_len
"""
OPEN_FILE_DECLARATIONS = OPEN_FILE_UPSTREAM + """        cdef bytes path_bytes
        cdef const char *path_chars
"""
OPEN_CALL_UPSTREAM = """            res = self.p.open_file(path.encode('UTF-8'))
"""
OPEN_CALL_RELEASING_GIL = """            path_bytes = path.encode('UTF-8')
            path_chars = path_bytes
            with nogil:
                res = self.p.open_file(path_chars)
"""
# Runs in a child interpreter: a decoder that holds the GIL would freeze the
# checking process itself. Opening a FIFO for reading blocks until it has a
# writer, and the non-blocking writer open succeeds only once the reader is
# inside open(). The main thread therefore reaches os._exit only if it ran
# while LibRaw was blocked opening the file.
OPEN_PROBE = """
import errno, os, sys, threading, time
import rawpy

fifo = sys.argv[1]
os.mkfifo(fifo)

def read():
    try:
        rawpy.imread(fifo)
    except Exception:
        pass

threading.Thread(target=read, daemon=True).start()
while True:
    try:
        os.close(os.open(fifo, os.O_WRONLY | os.O_NONBLOCK))
    except OSError as error:
        if error.errno != errno.ENXIO:
            raise
        time.sleep(0.02)
        continue
    os._exit(0)
"""
OPEN_PROBE_TIMEOUT_SECONDS = 30


def run(args, *, cwd=None, env=None):
    subprocess.run([str(arg) for arg in args], cwd=cwd, env=env, check=True)


def checkout(repository, commit, destination):
    """Fetch only an immutable revision; do not follow branches or submodules."""
    run(["git", "init", "--quiet", destination])
    run(["git", "fetch", "--quiet", "--depth=1", f"https://github.com/{repository}.git", commit], cwd=destination)
    run(["git", "checkout", "--quiet", "--detach", "FETCH_HEAD"], cwd=destination)
    actual = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=destination, text=True).strip()
    if actual != commit:
        raise RuntimeError(f"Wrong source revision for {repository}: {actual}")


def triplet():
    machine = platform.machine().lower()
    arch = {"arm64": "arm64", "aarch64": "arm64", "x86_64": "x64", "amd64": "x64"}.get(machine)
    system = {"darwin": "osx", "linux": "linux", "win32": "windows-static-md"}.get(sys.platform)
    if not arch or not system:
        raise RuntimeError(f"Unsupported native build: {sys.platform}/{machine}")
    return f"{arch}-{system}"


def build_dependencies(root, env):
    """Static codec dependencies keep the wheel independent of system installs."""
    vcpkg = root / "vcpkg"
    checkout("microsoft/vcpkg", VCPKG_COMMIT, vcpkg)
    env["VCPKG_ROOT"] = str(vcpkg)
    if sys.platform == "win32":
        run(["cmd", "/c", str(vcpkg / "bootstrap-vcpkg.bat"), "-disableMetrics"], env=env)
    else:
        run([vcpkg / "bootstrap-vcpkg.sh", "-disableMetrics"], env=env)
    target = triplet()
    if sys.platform == "darwin":
        # Match Vireo's minimum OS, including the static libraries. An overlay
        # makes this part of vcpkg's ABI/cache key, unlike an ambient compiler flag.
        overlay = root / "triplets"
        overlay.mkdir()
        arch = target.split("-", 1)[0]
        (overlay / f"{target}.cmake").write_text(
            f"set(VCPKG_TARGET_ARCHITECTURE {arch})\n"
            "set(VCPKG_CRT_LINKAGE dynamic)\nset(VCPKG_LIBRARY_LINKAGE static)\n"
            "set(VCPKG_CMAKE_SYSTEM_NAME Darwin)\nset(VCPKG_OSX_DEPLOYMENT_TARGET 11.0)\n")
        env["VCPKG_OVERLAY_TRIPLETS"] = str(overlay)
    run([vcpkg / ("vcpkg.exe" if sys.platform == "win32" else "vcpkg"), "install",
         "zlib", "libjpeg-turbo[jpeg8]", "jasper", "lcms", f"--triplet={target}", "--recurse"], env=env)
    prefix = vcpkg / "installed" / target
    env["CMAKE_PREFIX_PATH"] = str(prefix)
    env["CMAKE_TOOLCHAIN_FILE"] = str(vcpkg / "scripts/buildsystems/vcpkg.cmake")
    env["VCPKG_TARGET_TRIPLET"] = target
    return prefix


def expected_provenance():
    return {"rawpy": RAWPY_COMMIT, "libraw": LIBRAW_COMMIT, "libraw_cmake": CMAKE_COMMIT,
            "vcpkg": VCPKG_COMMIT, "version": VERSION, "patches": PATCHES}


def release_gil_in_open_file(wrapper):
    """Return rawpy's Cython wrapper with the POSIX open_file call made without the GIL."""
    for upstream in (OPEN_FILE_UPSTREAM, OPEN_CALL_UPSTREAM):
        if wrapper.count(upstream) != 1:
            raise RuntimeError("rawpy's open_file no longer matches the pinned source; "
                               "review the GIL patch in build_rawpy_snapshot.py")
    return (wrapper.replace(OPEN_FILE_UPSTREAM, OPEN_FILE_DECLARATIONS)
            .replace(OPEN_CALL_UPSTREAM, OPEN_CALL_RELEASING_GIL))


def prepare_sources(root, prefix):
    source = root / "rawpy"
    checkout("letmaik/rawpy", RAWPY_COMMIT, source)
    checkout("LibRaw/LibRaw", LIBRAW_COMMIT, source / "external/LibRaw")
    checkout("LibRaw/LibRaw-cmake", CMAKE_COMMIT, source / "external/LibRaw-cmake")
    (source / "rawpy/_version.py").write_text(f'__version__ = "{VERSION}"\n')
    wrapper = source / "rawpy/_rawpy.pyx"
    wrapper.write_text(release_gil_in_open_file(wrapper.read_text()))
    (source / "rawpy/vireo-build.json").write_text(json.dumps(expected_provenance(), indent=2) + "\n")
    # The licenses travel with both the wheel and the frozen app's metadata.
    licenses = source / "vireo-licenses"
    licenses.mkdir()
    for name in ("COPYRIGHT", "LICENSE.LGPL", "LICENSE.CDDL"):
        shutil.copyfile(source / "external/LibRaw" / name, licenses / f"LibRaw-{name}")
    for copyright_file in (prefix / "share").glob("*/copyright"):
        shutil.copyfile(copyright_file, licenses / f"{copyright_file.parent.name}-LICENSE.txt")
    project = source / "pyproject.toml"
    project.write_text(project.read_text().replace('license = "MIT"',
                       'license = "MIT AND LGPL-2.1-only"\nlicense-files = ["LICENSE", "vireo-licenses/*"]'))
    setup = source / "setup.py"
    setup.write_text(setup.read_text().replace('["py.typed", "*.pyi"]',
                     '["py.typed", "*.pyi", "vireo-build.json"]'))
    return source


def check_installation():
    """Fail closed before freezing an older or incompatible decoder."""
    import rawpy

    provenance_path = Path(rawpy.__file__).with_name("vireo-build.json")
    if rawpy.__version__ != VERSION or tuple(rawpy.libraw_version) != LIBRAW_VERSION:
        raise RuntimeError(f"Expected rawpy {VERSION} / LibRaw {LIBRAW_VERSION}; got "
                           f"{rawpy.__version__} / {rawpy.libraw_version}. "
                           "Run python scripts/build_rawpy_snapshot.py first.")
    if tuple(rawpy.libraw_version_compiled) != LIBRAW_VERSION:
        raise RuntimeError("rawpy was compiled against different LibRaw headers")
    provenance = json.loads(provenance_path.read_text())
    if provenance != expected_provenance():
        raise RuntimeError("rawpy snapshot source provenance does not match. "
                           "Run python scripts/build_rawpy_snapshot.py again.")
    missing = [name for name in REQUIRED_FLAGS if not rawpy.flags.get(name)]
    if missing:
        raise RuntimeError(f"Custom LibRaw lost existing codec features: {missing}")
    check_open_releases_gil()
    print(f"RAW decoder: rawpy {rawpy.__version__}, LibRaw {rawpy.libraw_version}; codecs verified")


def check_open_releases_gil():
    """Fail when opening a RAW file would block the other Python threads.

    Skipped where the probe cannot run: Windows has no FIFO (and upstream
    already releases the GIL there), and a frozen executable cannot start a
    child interpreter; its wheel passed this check before it was frozen.
    """
    if sys.platform == "win32" or getattr(sys, "frozen", False):
        return
    with tempfile.TemporaryDirectory(prefix="vireo-rawpy-gil-") as directory:
        try:
            subprocess.run([sys.executable, "-c", OPEN_PROBE, os.path.join(directory, "blocked.NEF")],
                           check=True, timeout=OPEN_PROBE_TIMEOUT_SECONDS)
        except subprocess.TimeoutExpired:
            raise RuntimeError("rawpy holds the GIL while it opens a file, so a stalled network share "
                               "would freeze Vireo. Run python scripts/build_rawpy_snapshot.py again.") from None


def build(output):
    if any(char.isspace() for char in tempfile.gettempdir()):
        raise RuntimeError("rawpy's CMake wrapper requires a temporary directory without spaces. "
                           "Set TMPDIR (macOS/Linux) or TMP and TEMP (Windows) to a path without whitespace.")
    output.mkdir(parents=True, exist_ok=True)
    env = os.environ.copy()
    # Do not inherit a machine-specific system LibRaw or enable GPL demosaic packs.
    env["RAWPY_USE_SYSTEM_LIBRAW"] = "0"
    env["RAWPY_BUILD_GPL_CODE"] = "0"
    env["CMAKE_BUILD_PARALLEL_LEVEL"] = "4"
    env["VCPKG_MAX_CONCURRENCY"] = "4"
    if sys.platform == "darwin":
        env["MACOSX_DEPLOYMENT_TARGET"] = "11.0"
    with tempfile.TemporaryDirectory(prefix="vireo-rawpy-") as directory:
        root = Path(directory)
        prefix = build_dependencies(root, env)
        source = prepare_sources(root, prefix)
        # Publish the complete modified library/wrapper sources alongside releases.
        archive = output / f"vireo-rawpy-sources-{sys.platform}-{platform.machine().lower()}.tar.gz"
        with tarfile.open(archive, "w:gz") as bundle:
            bundle.add(source, arcname="rawpy", filter=source_filter)
            bundle.add(__file__, arcname="build_rawpy_snapshot.py")
        wheel_dir = root / "wheels"
        wheel_dir.mkdir()
        run([sys.executable, "-m", "pip", "wheel", source, "--no-deps", "--wheel-dir", wheel_dir], env=env)
        wheels = list(wheel_dir.glob(f"rawpy-{VERSION}-*.whl"))
        if len(wheels) != 1:
            raise RuntimeError(f"Expected one newly built rawpy wheel, found {wheels}")
        wheel = output / wheels[0].name
        shutil.copyfile(wheels[0], wheel)
    run([sys.executable, "-m", "pip", "install", "--force-reinstall", "--no-deps", wheel])
    # A new interpreter verifies the installed wheel, not cached imports.
    run([sys.executable, __file__, "--check"])


def source_filter(item):
    # The upstream test folder holds large camera photographs, not library sources.
    if ".git" in Path(item.name).parts or item.name.startswith("rawpy/test"):
        return None
    return item


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true", help="Verify the installed decoder without building")
    parser.add_argument("--output", type=Path, default=Path("build/rawpy-snapshot"))
    args = parser.parse_args()
    if args.check:
        check_installation()
    else:
        build(args.output.resolve())


if __name__ == "__main__":
    main()
