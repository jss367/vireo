"""Host-side launcher. Only the installed controller can run outside Bubblewrap."""

import os
import shutil
import subprocess
import tarfile
from pathlib import Path

BASE = Path.home() / ".local/share/vireo-qa"
STORE = Path.home() / ".local/state/vireo-qa"
BIN = BASE / "bin"
REPO = BASE / "source.git"
REMOTE = "https://github.com/jss367/vireo.git"


def git(*args):
    return subprocess.check_output(["git", "--git-dir", REPO, *args], text=True, timeout=120).strip()


def update():
    git("fetch", "-q", "--no-tags", "--depth=100", REMOTE, "+refs/heads/main:refs/heads/main")
    return git("rev-parse", "refs/heads/main")


def materialize(sha, dest):
    dest.mkdir()
    with subprocess.Popen(["git", "--git-dir", REPO, "archive", sha], stdout=subprocess.PIPE) as proc:
        with tarfile.open(fileobj=proc.stdout, mode="r|") as archive:
            archive.extractall(dest, filter="data")
        if proc.wait():
            raise RuntimeError("Could not extract Vireo")
    # Allow a reviewed controller to start covering an older main before the
    # regression test and workflow land. Once merged, use the revision's test.
    target = dest / "tests/e2e/test_library_inflight.py"
    if not target.exists():
        shutil.copyfile(BIN / target.name, target)


def command(src, output, args, *, private=False, env=None):
    settings = {
        "PYTHONPATH": "/deps/decoder",
        "PATH": "/deps/usr/bin:/venv/bin:/usr/bin:/bin",
        "LD_LIBRARY_PATH": "/deps/usr/lib/x86_64-linux-gnu",
        "PERL5LIB": "/deps/usr/share/perl5",
        "HOME": "/home/test", "LANG": "C.UTF-8", "TZ": "UTC",
        "OPENBLAS_NUM_THREADS": "1", "OMP_NUM_THREADS": "2",
        "PYTHONDONTWRITEBYTECODE": "1", "VIREO_DISABLE_STARTUP_BACKFILL_TIMERS": "1",
        "HF_HUB_OFFLINE": "1", **(env or {}),
    }
    cmd = ["bwrap", "--die-with-parent", "--new-session", "--unshare-all", "--clearenv",
           "--proc", "/proc", "--dev", "/dev", "--tmpfs", "/tmp", "--dir", "/home/test"]
    for key, value in settings.items():
        cmd.extend(["--setenv", key, str(value)])
    for name in ("bin", "lib", "lib64"):
        cmd.extend(["--symlink", "usr/" + name, "/" + name])
    for path in ("/usr", "/opt/google/chrome", "/etc/fonts", "/etc/ld.so.cache",
                 "/etc/alternatives", "/etc/mime.types", "/etc/passwd", "/etc/group", "/etc/ssl/certs"):
        if os.path.exists(path):
            cmd.extend(["--ro-bind", path, path])
    for item in ("venv", "deps", "raw", "bin"):
        cmd.extend(["--ro-bind", BASE / item, "/qa" if item == "bin" else "/" + item])
    if private:
        for name in ("fixtures", "models"):
            cmd.extend(["--ro-bind", BASE / name, "/" + name])
    cmd.extend(["--bind", src, "/src", "--bind", output, "/results", "--chdir", "/src"])
    return list(map(str, [*cmd, "/venv/bin/python", *args]))
