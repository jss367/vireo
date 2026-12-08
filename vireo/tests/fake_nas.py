"""A fake ``ssh`` for tests of remote-target imports.

The script drops ssh's options and the ``user@host`` target and runs the
remote command locally with ``sh -c``, so ``RemoteDestination`` runs its
real NAS program against a local directory standing in for the NAS.
``FAKE_SSH_MODE`` makes it fail the way a real ssh does: ``down`` (a
connection timeout, exit 255), ``denied`` (a refused key) or
``truncate`` (an answer cut off before its end line) or ``hang`` (a NAS
that never answers).
"""

import stat
import sys
from pathlib import Path

FAKE_SSH = """#!{python}
import os, sys
a = sys.argv[1:]
while a and a[0].startswith("-"):
    a = a[2:] if a[0] in ("-o", "-p", "-i", "-l") else a[1:]
mode = os.environ.get("FAKE_SSH_MODE", "")
if mode == "down":
    sys.stderr.write("ssh: connect to host nas port 22: Connection timed out\\n")
    sys.exit(255)
if mode == "denied":
    sys.stderr.write("me@nas: Permission denied (publickey).\\n")
    sys.exit(255)
if mode == "hang":
    import time
    time.sleep(600)
    sys.exit(0)
if mode == "truncate":
    import subprocess
    out = subprocess.run(["sh", "-c", " ".join(a[1:])], capture_output=True, stdin=sys.stdin).stdout
    sys.stdout.buffer.write(out.rsplit(b'{{"end": true}}', 1)[0])
    sys.exit(0)
# ssh joins the remote command's words with spaces, as rsync relies on.
os.execvp("sh", ["sh", "-c", " ".join(a[1:])])
"""


def write_fake_ssh(folder: Path) -> str:
    """Write the fake ``ssh`` into ``folder`` and return its path.

    Skips the calling test on Windows: the script is run through its
    shebang and hands NAS commands to ``sh``, so Windows can't execute it
    and ``resolve_ssh_bin`` would fall back to the real ``ssh``.
    """
    if sys.platform == "win32":
        import pytest

        pytest.skip("the fake NAS needs a POSIX shell")
    ssh = Path(folder) / "fake_ssh"
    ssh.write_text(FAKE_SSH.format(python=sys.executable))
    ssh.chmod(ssh.stat().st_mode | stat.S_IEXEC)
    return str(ssh)
