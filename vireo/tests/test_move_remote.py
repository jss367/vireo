"""Tests for remote (SSH) folder moves and the remote-target plumbing.

The transport/verify/existence touchpoints shell out to ssh/rsync, so the
move_folder tests here monkeypatch those three seams and exercise the
branching, catalog-repoint, and verify-gated delete logic without a network.
"""

import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

import config as cfg
import move as move_mod
import pytest
from db import Database
from services import photo_ingest, workspace_folders

# --------------------------------------------------------------------------
# Pure helpers — no SSH/rsync needed.
# --------------------------------------------------------------------------

def test_sanitize_subpath_basic():
    assert move_mod.sanitize_subpath("") == ""
    assert move_mod.sanitize_subpath(None) == ""
    assert move_mod.sanitize_subpath("USA/2026/") == "USA/2026"
    assert move_mod.sanitize_subpath("USA//2026") == "USA/2026"
    assert move_mod.sanitize_subpath("a/./b") == "a/b"


def test_sanitize_subpath_rejects_traversal():
    with pytest.raises(ValueError):
        move_mod.sanitize_subpath("../escape")
    with pytest.raises(ValueError):
        move_mod.sanitize_subpath("a/../../b")


def test_sanitize_subpath_rejects_absolute():
    # An absolute input must not be silently normalized into a relative segment:
    # '/foo' previously slipped through as 'foo' and landed under a different
    # base than the user typed. Reject POSIX, Windows-backslash, and drive
    # forms so the contract matches the docstring.
    with pytest.raises(ValueError):
        move_mod.sanitize_subpath("/USA/2026")
    with pytest.raises(ValueError):
        move_mod.sanitize_subpath("\\\\server\\share")
    with pytest.raises(ValueError):
        move_mod.sanitize_subpath("C:\\foo")


def test_build_remote_move_spec_joins_both_bases():
    target = {
        "host": "nas", "user": "me", "port": 22, "ssh_key": "",
        "remote_path": "/volume1/Photography",
        "mount_path": "/Volumes/Photography", "bwlimit_kbps": 0,
    }
    spec = move_mod.build_remote_move_spec(target, "USA/2026", "/usr/bin/rsync")
    assert spec["ssh_dest_base"] == "/volume1/Photography/USA/2026"
    assert spec["mount_dest_base"] == os.path.join(
        "/Volumes/Photography", "USA", "2026")
    assert spec["rsync_bin"] == "/usr/bin/rsync"
    assert spec["host"] == "nas" and spec["user"] == "me"


def test_build_remote_move_spec_no_subpath():
    target = {"host": "nas", "user": "me", "remote_path": "/volume1/Photo",
              "mount_path": "/Volumes/Photo"}
    spec = move_mod.build_remote_move_spec(target, "", "rsync")
    assert spec["ssh_dest_base"] == "/volume1/Photo"
    assert spec["mount_dest_base"] == "/Volumes/Photo"


def test_build_remote_move_spec_bad_subpath_raises():
    target = {"host": "nas", "user": "me", "remote_path": "/v", "mount_path": "/m"}
    with pytest.raises(ValueError):
        move_mod.build_remote_move_spec(target, "../x", "rsync")


# Windows has no execute bit; executability is defined by extension (PATHEXT).
_EXE_SUFFIX = ".exe" if sys.platform == "win32" else ""


def test_resolve_rsync_bin(tmp_path, monkeypatch):
    monkeypatch.setattr(move_mod.remote, "_BUNDLED_RSYNC_CANDIDATES", ())
    monkeypatch.setattr(move_mod.remote, "_platform_rsync_candidates", lambda: ())
    monkeypatch.delenv("VIREO_RSYNC_BIN", raising=False)
    # Nothing available -> None.
    assert move_mod.resolve_rsync_bin("") is None
    # An explicit executable path wins.
    fake = tmp_path / f"rsync{_EXE_SUFFIX}"
    fake.write_text("#!/bin/sh\n")
    fake.chmod(0o755)
    assert move_mod.resolve_rsync_bin(str(fake)) == str(fake)
    # A configured non-executable path is ignored.
    plain = tmp_path / "notexec"
    plain.write_text("x")
    plain.chmod(0o644)
    assert move_mod.resolve_rsync_bin(str(plain)) is None


def test_resolve_rsync_bin_env_override(tmp_path, monkeypatch):
    monkeypatch.setattr(move_mod.remote, "_BUNDLED_RSYNC_CANDIDATES", ())
    monkeypatch.setattr(move_mod.remote, "_platform_rsync_candidates", lambda: ())
    fake = tmp_path / f"rsync{_EXE_SUFFIX}"
    fake.write_text("#!/bin/sh\n")
    fake.chmod(0o755)
    monkeypatch.setenv("VIREO_RSYNC_BIN", str(fake))
    assert move_mod.resolve_rsync_bin("") == str(fake)


def test_resolve_rsync_bin_finds_linux_path_via_platform_candidates(
        tmp_path, monkeypatch):
    """On a Linux host with no config and no bundled rsync, resolve_rsync_bin
    should still find a usable GNU rsync via the platform-aware candidates
    ($PATH / /usr/bin/rsync). macOS-only candidate avoidance is intentionally
    macOS-only — every other major OS ships GNU rsync at those locations."""
    monkeypatch.setattr(move_mod.remote, "_BUNDLED_RSYNC_CANDIDATES", ())
    monkeypatch.delenv("VIREO_RSYNC_BIN", raising=False)

    # Pretend a usable rsync is discoverable on $PATH at tmp_path/rsync.
    # Use _EXE_SUFFIX so the Windows leg of the CI matrix (which judges
    # executability by PATHEXT) treats this file as executable.
    fake = tmp_path / f"rsync{_EXE_SUFFIX}"
    fake.write_text("#!/bin/sh\n")
    fake.chmod(0o755)

    monkeypatch.setattr(
        move_mod.remote, "_platform_rsync_candidates",
        lambda: (str(fake),))

    assert move_mod.resolve_rsync_bin("") == str(fake)


def test_platform_rsync_candidates_excludes_darwin(monkeypatch):
    """macOS's /usr/bin/rsync is openrsync (can't drive SSH), so on darwin the
    platform-aware probe must return empty — the bundled Homebrew/MacPorts
    candidates handle macOS, and including /usr/bin/rsync would silently
    auto-select an unusable binary."""
    monkeypatch.setattr(move_mod.remote.sys, "platform", "darwin")
    assert move_mod._platform_rsync_candidates() == ()


def test_platform_rsync_candidates_includes_usr_bin_on_linux(monkeypatch):
    """On Linux/BSD/Windows, /usr/bin/rsync is GNU rsync. The probe must offer
    it as a candidate so an unconfigured Linux install has a usable default."""
    monkeypatch.setattr(move_mod.remote.sys, "platform", "linux")
    monkeypatch.setattr(move_mod.remote.shutil, "which", lambda name: None)
    assert "/usr/bin/rsync" in move_mod._platform_rsync_candidates()


def test_coerce_remote_target_drops_incomplete():
    assert cfg._coerce_remote_target({"host": "h", "user": "u"}) is None
    assert cfg._coerce_remote_target({"host": "h", "remote_path": "/p"}) is None
    assert cfg._coerce_remote_target("not a dict") is None


def test_coerce_remote_target_drops_relative_remote_path():
    """A relative remote_path like "Photos" would ship to rsync as
    user@host:Photos/<folder> and resolve under the SSH user's remote cwd,
    while the catalog gets repointed to the absolute mount_path — i.e. the
    verified copy ends up at a different remote location than the path Vireo
    records. The coerce path drops these entries so they never reach the
    settings dropdown."""
    assert cfg._coerce_remote_target({
        "host": "nas", "user": "me", "remote_path": "Photos",
    }) is None
    assert cfg._coerce_remote_target({
        "host": "nas", "user": "me", "remote_path": "volume1/Photo",
    }) is None
    # A Windows-form path is also rejected — the NAS is POSIX, and
    # backslashes/drive letters wouldn't survive the SSH-side shell intact.
    assert cfg._coerce_remote_target({
        "host": "nas", "user": "me", "remote_path": r"C:\Photos",
    }) is None
    # The absolute counterpart is accepted.
    assert cfg._coerce_remote_target({
        "host": "nas", "user": "me", "remote_path": "/volume1/Photo",
    }) is not None


def test_rsync_dest_spec_brackets_ipv6_hosts():
    """rsync parses the FIRST colon in ``user@host:path`` as the host/path
    separator, so an IPv6 literal like ``2001:db8::1`` must be wrapped in
    brackets — ``me@2001:db8::1:/volume/x`` ships to ssh as host ``2001``
    with remote command ``db8::1:/volume/x``, so the transfer goes to the
    wrong machine or fails. DNS names and IPv4 addresses don't contain a
    colon and pass through unchanged."""
    # IPv4 / DNS host — bare host, no brackets.
    assert move_mod.rsync_dest_spec(
        {"user": "me", "host": "nas"}, "/volume1/x") == "me@nas:/volume1/x"
    assert move_mod.rsync_dest_spec(
        {"user": "me", "host": "10.0.0.5"}, "/x") == "me@10.0.0.5:/x"

    # IPv6 literal — bracketed.
    assert move_mod.rsync_dest_spec(
        {"user": "me", "host": "2001:db8::1"}, "/volume1/x"
    ) == "me@[2001:db8::1]:/volume1/x"
    # Compressed form is also IPv6 — must bracket.
    assert move_mod.rsync_dest_spec(
        {"user": "me", "host": "::1"}, "/x") == "me@[::1]:/x"
    # IPv6 with zone id (uncommon but legal) still contains colons.
    assert move_mod.rsync_dest_spec(
        {"user": "me", "host": "fe80::1%eth0"}, "/x"
    ) == "me@[fe80::1%eth0]:/x"


def test_coerce_remote_target_coerces_and_defaults():
    t = cfg._coerce_remote_target({
        "host": "nas", "user": "me", "remote_path": "/volume1/Photo",
        "port": "2222", "bwlimit_kbps": "2048",
    })
    assert t["port"] == 2222
    assert t["bwlimit_kbps"] == 2048
    assert t["name"] == "me@nas"  # default name
    assert t["id"]  # an id is always assigned
    assert t["mount_path"] == ""


# --------------------------------------------------------------------------
# Remote move_folder — SSH seams monkeypatched.
# --------------------------------------------------------------------------

@pytest.fixture
def remote_env(tmp_path, monkeypatch):
    db = Database(str(tmp_path / "test.db"))
    ws_id = db.ensure_default_workspace()
    db.commit()
    db.set_active_workspace(ws_id)

    src = tmp_path / "src"
    src.mkdir()
    (src / "a.nef").write_bytes(b"\x00" * 50)
    (src / "b.nef").write_bytes(b"\x00" * 60)
    fid = workspace_folders.add_folder(db, str(src), name="trip")
    photo_ingest.add_photo(db, folder_id=fid, filename="a.nef", extension=".nef",
                 file_size=50, file_mtime=1.0)
    photo_ingest.add_photo(db, folder_id=fid, filename="b.nef", extension=".nef",
                 file_size=60, file_mtime=2.0)

    remote = {
        "host": "nas", "user": "me", "port": 22, "ssh_key": "",
        "bwlimit_kbps": 0, "rsync_bin": "/usr/bin/rsync",
        "ssh_dest_base": "/volume1/Photography",
        "mount_dest_base": str(tmp_path / "mount"),
    }
    # Default the parent-dir mkdir to success so individual tests don't have
    # to. The dedicated mkdir tests below override this where it matters.
    monkeypatch.setattr(move_mod.folder_transfer, "_remote_mkdir_p",
                        lambda r, p: (True, ""))
    # Default the pre-merge content-conflict probe to "no conflict" so the
    # existing merge tests don't have to shell out to rsync just to traverse
    # the conflict gate. The dedicated tests below override it where the
    # probe finding (or failing) is the point.
    monkeypatch.setattr(move_mod.folder_target, "_find_remote_content_conflict",
                        lambda *a, **k: None)
    return {"db": db, "src": src, "fid": fid, "remote": remote,
            "tmp_path": tmp_path}


def test_remote_move_success_repoints_catalog_to_mount(remote_env, monkeypatch):
    """A verified remote move deletes originals and repoints the folder at the
    LOCAL MOUNT path (not the NAS path), so photos stay in the library."""
    env = remote_env
    calls = {}

    def fake_rsync(src_path, dest_spec, flags, total, cb, rsync_bin="rsync",
                   extra_args=None, **kw):
        calls["dest_spec"] = dest_spec
        calls["rsync_bin"] = rsync_bin
        calls["extra_args"] = list(extra_args or [])
        return (0, "", False)

    monkeypatch.setattr(move_mod.folder_target, "_remote_dir_exists", lambda r, p: False)
    monkeypatch.setattr(move_mod.folder_transfer, "_run_rsync_streamed", fake_rsync)
    monkeypatch.setattr(move_mod.folder_transfer, "_remote_verify_complete",
                        lambda *a, **k: None)

    result = move_mod.move_folder(
        db=env["db"], folder_id=env["fid"], destination="",
        remote=env["remote"])

    assert result["moved"] == 2
    assert result["errors"] == []
    # rsync addressed the SSH target, with the bundled binary + ssh transport.
    assert calls["dest_spec"] == "me@nas:/volume1/Photography/trip"
    assert calls["rsync_bin"] == "/usr/bin/rsync"
    # Partials go to a dot-prefixed subdir so they don't collide with
    # --ignore-existing on retry; --partial-dir implies --partial.
    assert "-e" in calls["extra_args"]
    assert "--partial-dir=.rsync-partial" in calls["extra_args"]
    # Originals deleted.
    assert not env["src"].exists()
    # Catalog now points at the LOCAL MOUNT path, not the NAS path.
    row = env["db"].conn.execute(
        "SELECT path FROM folders WHERE id = ?", (env["fid"],)).fetchone()
    assert row["path"] == os.path.join(str(env["tmp_path"] / "mount"), "trip")


def test_remote_move_verify_failure_preserves_originals(remote_env, monkeypatch):
    """If the remote --checksum verify reports a missing/differing file, the
    move must NOT delete the originals."""
    env = remote_env
    monkeypatch.setattr(move_mod.folder_target, "_remote_dir_exists", lambda r, p: False)
    monkeypatch.setattr(move_mod.folder_transfer, "_run_rsync_streamed",
                        lambda *a, **k: (0, "", False))
    monkeypatch.setattr(move_mod.folder_transfer, "_remote_verify_complete",
                        lambda *a, **k: ("b.nef", None))

    result = move_mod.move_folder(
        db=env["db"], folder_id=env["fid"], destination="",
        remote=env["remote"])

    assert result["moved"] == 0
    assert any("b.nef" in e for e in result["errors"])
    # Originals intact; catalog unchanged.
    assert (env["src"] / "a.nef").exists()
    row = env["db"].conn.execute(
        "SELECT path FROM folders WHERE id = ?", (env["fid"],)).fetchone()
    assert row["path"] == str(env["src"])


def test_remote_move_verify_error_preserves_originals(remote_env, monkeypatch):
    """A verification that couldn't run (SSH/rsync error) is treated as a
    failure — originals preserved, not deleted on an unconfirmed copy."""
    env = remote_env
    monkeypatch.setattr(move_mod.folder_target, "_remote_dir_exists", lambda r, p: False)
    monkeypatch.setattr(move_mod.folder_transfer, "_run_rsync_streamed",
                        lambda *a, **k: (0, "", False))
    monkeypatch.setattr(move_mod.folder_transfer, "_remote_verify_complete",
                        lambda *a, **k: ("__ERROR__", "connection reset"))

    result = move_mod.move_folder(
        db=env["db"], folder_id=env["fid"], destination="",
        remote=env["remote"])

    assert result["moved"] == 0
    assert (env["src"] / "a.nef").exists()


def test_remote_move_reports_rsync_that_cannot_start(remote_env, monkeypatch):
    """A configured GNU rsync that is not executable fails the move with a
    reported error instead of a raw ``PermissionError``."""
    env = remote_env
    monkeypatch.setattr(move_mod.folder_target, "_remote_dir_exists", lambda r, p: False)

    def _cannot_start(*a, **k):
        raise PermissionError(13, "Permission denied")

    monkeypatch.setattr(move_mod.transfer.subprocess, "Popen", _cannot_start)

    result = move_mod.move_folder(
        db=env["db"], folder_id=env["fid"], destination="",
        remote=env["remote"])

    assert result["moved"] == 0
    assert result["errors"] == [
        "Couldn't start rsync ('/usr/bin/rsync'): [Errno 13] Permission "
        "denied. Nothing was copied. Originals untouched."
    ]
    assert (env["src"] / "a.nef").exists()


def test_remote_move_missing_rsync_bin_errors(remote_env, monkeypatch):
    """No resolved GNU rsync -> clear error, nothing transferred or deleted."""
    env = remote_env
    env["remote"]["rsync_bin"] = None
    monkeypatch.setattr(move_mod.folder_target, "_remote_dir_exists", lambda r, p: False)

    result = move_mod.move_folder(
        db=env["db"], folder_id=env["fid"], destination="",
        remote=env["remote"])

    assert result["moved"] == 0
    assert any("rsync" in e.lower() for e in result["errors"])
    assert (env["src"] / "a.nef").exists()


def test_remote_move_existing_dest_without_merge_needs_merge(remote_env, monkeypatch):
    """An existing remote destination without merge returns needs_merge, like
    the local path, so the UI can prompt to merge/resume."""
    env = remote_env
    monkeypatch.setattr(move_mod.folder_target, "_remote_dir_exists", lambda r, p: True)
    monkeypatch.setattr(move_mod.folder_transfer, "_run_rsync_streamed",
                        lambda *a, **k: (0, "", False))

    result = move_mod.move_folder(
        db=env["db"], folder_id=env["fid"], destination="", merge=False,
        remote=env["remote"])

    assert result.get("needs_merge") is True
    assert result["moved"] == 0
    assert (env["src"] / "a.nef").exists()


def test_remote_move_merge_uses_ignore_existing(remote_env, monkeypatch):
    """A merge into an existing remote dest passes --ignore-existing to rsync."""
    env = remote_env
    seen = {}

    def fake_rsync(src_path, dest_spec, flags, total, cb, rsync_bin="rsync",
                   extra_args=None, **kw):
        seen["flags"] = list(flags or [])
        return (0, "", False)

    monkeypatch.setattr(move_mod.folder_target, "_remote_dir_exists", lambda r, p: True)
    monkeypatch.setattr(move_mod.folder_transfer, "_run_rsync_streamed", fake_rsync)
    monkeypatch.setattr(move_mod.folder_transfer, "_remote_verify_complete",
                        lambda *a, **k: None)

    result = move_mod.move_folder(
        db=env["db"], folder_id=env["fid"], destination="", merge=True,
        remote=env["remote"])

    assert result["moved"] == 2
    assert "--ignore-existing" in seen["flags"]


def test_remote_move_merge_uses_partial_dir_for_resume(remote_env, monkeypatch):
    """A merge/resume must use --partial-dir, not bare --partial: otherwise a
    stalled file would be left at the destination filename and skipped by
    --ignore-existing on every retry, stranding it short of complete forever."""
    env = remote_env
    seen = {}

    def fake_rsync(src_path, dest_spec, flags, total, cb, rsync_bin="rsync",
                   extra_args=None, **kw):
        seen["extra_args"] = list(extra_args or [])
        return (0, "", False)

    monkeypatch.setattr(move_mod.folder_target, "_remote_dir_exists", lambda r, p: True)
    monkeypatch.setattr(move_mod.folder_transfer, "_run_rsync_streamed", fake_rsync)
    monkeypatch.setattr(move_mod.folder_transfer, "_remote_verify_complete",
                        lambda *a, **k: None)

    move_mod.move_folder(
        db=env["db"], folder_id=env["fid"], destination="", merge=True,
        remote=env["remote"])

    assert "--partial-dir=.rsync-partial" in seen["extra_args"]
    # Bare --partial must not also appear: it would put partials back at the
    # destination filename and re-introduce the --ignore-existing collision.
    assert "--partial" not in seen["extra_args"]


def test_remote_merge_refuses_when_content_conflict_found(
        remote_env, monkeypatch):
    """A remote merge must run the same pre-copy content-conflict check the
    local path runs. If a same-name destination file differs in content,
    refuse with NOTHING copied — otherwise --ignore-existing would still copy
    every MISSING source file to the NAS first, and only the post-transfer
    --checksum verify would catch the conflict, leaving stray files behind."""
    env = remote_env
    called = {"rsync": False, "verify": False}

    def fake_rsync(*a, **k):
        called["rsync"] = True
        return (0, "", False)

    def fake_verify(*a, **k):
        called["verify"] = True
        return None

    monkeypatch.setattr(move_mod.folder_target, "_remote_dir_exists", lambda r, p: True)
    monkeypatch.setattr(move_mod.folder_target, "_find_remote_content_conflict",
                        lambda *a, **k: ("b.nef", None))
    monkeypatch.setattr(move_mod.folder_transfer, "_run_rsync_streamed", fake_rsync)
    monkeypatch.setattr(move_mod.folder_transfer, "_remote_verify_complete", fake_verify)

    result = move_mod.move_folder(
        db=env["db"], folder_id=env["fid"], destination="", merge=True,
        remote=env["remote"])

    assert result["moved"] == 0
    assert any("b.nef" in e and "different content" in e
               for e in result["errors"])
    # Refusal must precede any transfer or verify SSH call so nothing lands
    # on the NAS.
    assert called["rsync"] is False
    assert called["verify"] is False
    assert (env["src"] / "a.nef").exists()


def test_remote_merge_refuses_when_conflict_probe_errors(
        remote_env, monkeypatch):
    """A pre-merge conflict check that itself can't complete (SSH error,
    timeout, missing rsync) is treated as a refusal — proceeding would risk
    a partial transfer landing on the NAS without ever confirming the merge
    is safe. Same defensive stance as the inconclusive dest-exists probe."""
    env = remote_env
    called = {"rsync": False}

    def fake_rsync(*a, **k):
        called["rsync"] = True
        return (0, "", False)

    monkeypatch.setattr(move_mod.folder_target, "_remote_dir_exists", lambda r, p: True)
    monkeypatch.setattr(
        move_mod.folder_target, "_find_remote_content_conflict",
        lambda *a, **k: ("__ERROR__", "connection reset"))
    monkeypatch.setattr(move_mod.folder_transfer, "_run_rsync_streamed", fake_rsync)

    result = move_mod.move_folder(
        db=env["db"], folder_id=env["fid"], destination="", merge=True,
        remote=env["remote"])

    assert result["moved"] == 0
    assert any("could not run" in e.lower() and "connection reset" in e
               for e in result["errors"])
    assert called["rsync"] is False
    assert (env["src"] / "a.nef").exists()


def test_remote_merge_skips_conflict_check_for_fresh_move(
        remote_env, monkeypatch):
    """A FRESH remote move (dest doesn't exist) has nothing to conflict
    against — the destination tree is empty by definition. The conflict probe
    must NOT run, both to avoid the SSH round-trip and to preserve the
    "fresh transfer" semantics that omit --ignore-existing."""
    env = remote_env
    called = {"conflict": False}

    def fake_conflict(*a, **k):
        called["conflict"] = True
        return None

    monkeypatch.setattr(move_mod.folder_target, "_remote_dir_exists", lambda r, p: False)
    monkeypatch.setattr(move_mod.folder_target, "_find_remote_content_conflict",
                        fake_conflict)
    monkeypatch.setattr(move_mod.folder_transfer, "_run_rsync_streamed",
                        lambda *a, **k: (0, "", False))
    monkeypatch.setattr(move_mod.folder_transfer, "_remote_verify_complete",
                        lambda *a, **k: None)

    result = move_mod.move_folder(
        db=env["db"], folder_id=env["fid"], destination="",
        remote=env["remote"])

    assert result["moved"] == 2
    assert called["conflict"] is False


def test_remote_merge_conflict_check_targets_existing_files_only(
        tmp_path, monkeypatch):
    """The pre-merge probe must use ``rsync -an --existing --checksum``: any
    other shape silently breaks the contract. ``--existing`` is what filters
    out missing source files (legitimate transfers, not conflicts); without
    ``--checksum`` rsync would compare on size+mtime and miss same-size
    edits; without ``-n`` it would mutate the destination. Lock the shape in
    a test so a refactor can't quietly drop one of these flags."""
    seen = {"cmd": None}

    def fake_run(cmd, **kwargs):
        seen["cmd"] = list(cmd)
        # Mimic rsync's "nothing to transfer" output: empty stdout, rc=0.
        class _R:
            returncode = 0
            stdout = ""
            stderr = ""
        return _R()

    monkeypatch.setattr(move_mod.verify.subprocess, "run", fake_run)

    remote = {
        "host": "nas", "user": "me", "port": 22, "ssh_key": "",
        "bwlimit_kbps": 0, "rsync_bin": "/usr/bin/rsync",
        "ssh_dest_base": "/volume1/Photography",
        "mount_dest_base": str(tmp_path / "mount"),
    }
    out = move_mod._find_remote_content_conflict(
        "/usr/bin/rsync", str(tmp_path),
        "me@nas:/volume1/Photography/trip", remote)

    assert out is None
    cmd = seen["cmd"]
    assert "-an" in cmd
    assert "--existing" in cmd
    assert "--checksum" in cmd
    # Must address the SSH target, not a local path.
    assert any(arg.startswith("me@nas:") for arg in cmd)


def test_remote_move_refuses_relative_ssh_dest_base(remote_env, monkeypatch):
    """A relative ssh_dest_base would resolve under the SSH user's remote cwd
    (rsync target ``user@host:Photos/<folder>``), while catalog_path is the
    absolute mount_dest_base. A "verified" copy would then live at a
    different remote location than the path Vireo records — and the
    original would be deleted on that mis-recorded state. Refuse before
    any SSH probing or transfer happens. ``_coerce_remote_target`` already
    drops these at the config boundary; this guards direct callers
    (tests, ad-hoc scripts) that hand-build the remote dict."""
    env = remote_env
    env["remote"]["ssh_dest_base"] = "Photos"  # relative — not absolute POSIX

    called = {"rsync": False, "exists": False}

    def fake_rsync(*a, **k):
        called["rsync"] = True
        return (0, "", False)

    def fake_exists(*a, **k):
        called["exists"] = True
        return False

    monkeypatch.setattr(move_mod.folder_target, "_remote_dir_exists", fake_exists)
    monkeypatch.setattr(move_mod.folder_transfer, "_run_rsync_streamed", fake_rsync)

    result = move_mod.move_folder(
        db=env["db"], folder_id=env["fid"], destination="",
        remote=env["remote"])

    assert result["moved"] == 0
    assert any("absolute" in e.lower() and "remote" in e.lower()
               for e in result["errors"])
    # No SSH calls at all — refusal happens before any probing or transfer.
    assert called["rsync"] is False
    assert called["exists"] is False
    assert (env["src"] / "a.nef").exists()


def test_remote_move_refuses_relative_mount_dest_base(remote_env, monkeypatch):
    """A relative mount_dest_base would make resolve_folder_dest produce a
    relative catalog_path. After the SSH copy succeeds and originals are
    deleted, the DB row would point at a non-resolving path relative to the
    server cwd. Refuse before any transfer happens."""
    env = remote_env
    env["remote"]["mount_dest_base"] = "Photos"  # relative — not absolute

    called = {"rsync": False, "exists": False}

    def fake_rsync(*a, **k):
        called["rsync"] = True
        return (0, "", False)

    def fake_exists(*a, **k):
        called["exists"] = True
        return False

    monkeypatch.setattr(move_mod.folder_target, "_remote_dir_exists", fake_exists)
    monkeypatch.setattr(move_mod.folder_transfer, "_run_rsync_streamed", fake_rsync)

    result = move_mod.move_folder(
        db=env["db"], folder_id=env["fid"], destination="",
        remote=env["remote"])

    assert result["moved"] == 0
    assert any("absolute" in e.lower() for e in result["errors"])
    # No SSH calls at all — refusal happens before any probing or transfer.
    assert called["rsync"] is False
    assert called["exists"] is False
    assert (env["src"] / "a.nef").exists()


def test_remote_move_refuses_when_catalog_path_overlaps_source(
        remote_env, monkeypatch):
    """Codex P1: if the source folder is already on the configured local
    mount (src=/Volumes/Photography/trip, mount=/Volumes/Photography), the
    catalog_path the move resolves to overlaps the source. The SSH copy and
    --checksum verify would both pass against the same underlying tree, and
    the post-move rmtree(src) would wipe the only copy. The overlap guard
    must check catalog_path for remote moves, not just transfer_dest."""
    env = remote_env
    # Set the mount path to the source itself so the resolved catalog_path
    # (mount + folder name) is a child of the source — i.e. moving into a
    # subdirectory of the source via the configured local mount. After the
    # "copy" and verify, rmtree(src) would wipe both source and copy.
    env["remote"]["mount_dest_base"] = str(env["src"])

    called = {"rsync": False, "exists": False}

    def fake_rsync(*a, **k):
        called["rsync"] = True
        return (0, "", False)

    def fake_exists(*a, **k):
        called["exists"] = True
        return False

    monkeypatch.setattr(move_mod.folder_target, "_remote_dir_exists", fake_exists)
    monkeypatch.setattr(move_mod.folder_transfer, "_run_rsync_streamed", fake_rsync)

    result = move_mod.move_folder(
        db=env["db"], folder_id=env["fid"], destination="",
        remote=env["remote"])

    assert result["moved"] == 0
    assert any("overlap" in e.lower() for e in result["errors"])
    # No transfer happens.
    assert called["rsync"] is False
    # Source untouched.
    assert (env["src"] / "a.nef").exists()


def test_remote_move_uses_posix_join_for_transfer_dest(remote_env, monkeypatch):
    """The NAS-side rsync target must use forward slashes regardless of the
    client OS. os.path.join on Windows would build
    "/volume1/Photo\\trip"; rsync would then ship the backslash as part of
    the remote path and fail or write to the wrong directory."""
    env = remote_env
    captured = {}

    def fake_rsync(src_path, dest_spec, flags, total, cb, rsync_bin="rsync",
                   extra_args=None, **kw):
        captured["dest_spec"] = dest_spec
        return (0, "", False)

    monkeypatch.setattr(move_mod.folder_target, "_remote_dir_exists", lambda r, p: False)
    monkeypatch.setattr(move_mod.folder_transfer, "_run_rsync_streamed", fake_rsync)
    monkeypatch.setattr(move_mod.folder_transfer, "_remote_verify_complete",
                        lambda *a, **k: None)

    move_mod.move_folder(
        db=env["db"], folder_id=env["fid"], destination="",
        remote=env["remote"])

    # No backslashes in the rsync target — even though os.path.join on
    # Windows would have inserted one. Asserts the join was POSIX-only.
    assert "\\" not in captured["dest_spec"]
    assert captured["dest_spec"] == "me@nas:/volume1/Photography/trip"


def test_remote_move_brackets_ipv6_host_in_rsync_target(remote_env, monkeypatch):
    """End-to-end: an IPv6-literal host on the remote target must reach rsync
    as ``user@[addr]:path``. Otherwise rsync would parse the first colon as
    the host/path separator (rsync(1) single-colon remote form), ship to ssh
    as the wrong host, and the SSH probe at ``_remote_dir_exists`` — which
    talks directly to ssh, where ``user@host`` parses unambiguously — could
    succeed beforehand, masking the bug until the transfer itself."""
    env = remote_env
    env["remote"]["host"] = "2001:db8::1"
    captured = {}

    def fake_rsync(src_path, dest_spec, flags, total, cb, rsync_bin="rsync",
                   extra_args=None, **kw):
        captured["dest_spec"] = dest_spec
        return (0, "", False)

    monkeypatch.setattr(move_mod.folder_target, "_remote_dir_exists", lambda r, p: False)
    monkeypatch.setattr(move_mod.folder_transfer, "_run_rsync_streamed", fake_rsync)
    monkeypatch.setattr(move_mod.folder_transfer, "_remote_verify_complete",
                        lambda *a, **k: None)

    move_mod.move_folder(
        db=env["db"], folder_id=env["fid"], destination="",
        remote=env["remote"])

    # The IPv6 host is wrapped; the rsync side now has an unambiguous
    # host/path split at the bracket-then-colon boundary.
    assert captured["dest_spec"] == "me@[2001:db8::1]:/volume1/Photography/trip"


def test_remote_move_refuses_when_catalog_path_overlaps_tracked(remote_env, monkeypatch):
    """The local mount path the catalog is repointed to after a remote move
    must not overlap another tracked folder — that would copy the tree over
    SSH only to hit folders.path UNIQUE on the post-move repoint. Refuse the
    move before any SSH transfer happens."""
    env = remote_env
    # Pre-register a tracked folder at the resolved catalog_path.
    catalog_path = os.path.join(env["remote"]["mount_dest_base"], "trip")
    other_fid = workspace_folders.add_folder(env["db"], catalog_path, name="trip")
    assert other_fid != env["fid"]

    called = {"rsync": False, "exists": False}

    def fake_rsync(*a, **k):
        called["rsync"] = True
        return (0, "", False)

    def fake_exists(*a, **k):
        called["exists"] = True
        return False

    monkeypatch.setattr(move_mod.folder_target, "_remote_dir_exists", fake_exists)
    monkeypatch.setattr(move_mod.folder_transfer, "_run_rsync_streamed", fake_rsync)
    monkeypatch.setattr(move_mod.folder_transfer, "_remote_verify_complete",
                        lambda *a, **k: None)

    result = move_mod.move_folder(
        db=env["db"], folder_id=env["fid"], destination="",
        remote=env["remote"])

    assert result["moved"] == 0
    assert any("already manages" in e for e in result["errors"])
    # Nothing transferred — overlap detected before any SSH call.
    assert called["rsync"] is False
    # Source untouched.
    assert (env["src"] / "a.nef").exists()


def test_remote_move_refuses_when_ssh_probe_fails(remote_env, monkeypatch):
    """A failed SSH ``test -d`` probe (auth failure, connect timeout, ssh
    binary missing, etc.) must NOT collapse to "destination absent". Otherwise
    the move would proceed as a fresh transfer (omitting --ignore-existing)
    and overwrite same-name files on a real existing destination before the
    --checksum verify could preserve the originals. _remote_dir_exists returns
    None on probe failure; the caller must refuse the move."""
    env = remote_env
    called = {"rsync": False}

    def fake_rsync(*a, **k):
        called["rsync"] = True
        return (0, "", False)

    probes = []

    def failing_probe(r, p):
        probes.append(p)
        return None

    # None == "probe couldn't conclude" — caller must refuse, not assume False.
    monkeypatch.setattr(move_mod.folder_target, "_remote_dir_exists", failing_probe)
    monkeypatch.setattr(move_mod.folder_target, "PROBE_RETRY_DELAYS", (0, 0))
    monkeypatch.setattr(move_mod.folder_transfer, "_run_rsync_streamed", fake_rsync)
    monkeypatch.setattr(move_mod.folder_transfer, "_remote_verify_complete",
                        lambda *a, **k: None)

    result = move_mod.move_folder(
        db=env["db"], folder_id=env["fid"], destination="",
        remote=env["remote"])

    assert result["moved"] == 0
    assert any("ssh" in e.lower() and "3 tries" in e
               for e in result["errors"])
    # Every try ran before the move gave up.
    assert len(probes) == 3
    # Crucially: rsync was NOT invoked. The transient probe failure must not
    # be silently treated as "fresh transfer ok".
    assert called["rsync"] is False
    # Source untouched.
    assert (env["src"] / "a.nef").exists()


def test_remote_move_retries_an_inconclusive_ssh_probe(remote_env, monkeypatch):
    """One dropped SSH session must not fail a move: an inconclusive probe
    (None) is repeated, and the move goes ahead on the first real answer."""
    env = remote_env
    answers = [None, None, False]
    called = {"rsync": False}

    def flaky_probe(r, p):
        return answers.pop(0)

    def fake_rsync(*a, **k):
        called["rsync"] = True
        return (0, "", False)

    monkeypatch.setattr(move_mod.folder_target, "_remote_dir_exists", flaky_probe)
    monkeypatch.setattr(move_mod.folder_target, "PROBE_RETRY_DELAYS", (0, 0))
    monkeypatch.setattr(move_mod.folder_transfer, "_run_rsync_streamed", fake_rsync)

    move_mod.move_folder(
        db=env["db"], folder_id=env["fid"], destination="",
        remote=env["remote"])

    assert answers == []
    assert called["rsync"] is True


def test_remote_probe_retry_stops_at_a_cancel(remote_env, monkeypatch):
    """A cancel requested while the probe waits to retry ends the move at the
    job's checkpoint, before another SSH session starts."""
    from job_runner.work_control import JobCancelled

    env = remote_env
    probes = []

    class CancelledControl:
        def checkpoint(self):
            # The cancel arrives after the first probe has failed.
            if probes:
                raise JobCancelled("cancelled")

    def failing_probe(r, p):
        probes.append(p)
        return None

    monkeypatch.setattr(move_mod.folder_target, "_remote_dir_exists", failing_probe)
    monkeypatch.setattr(move_mod.folder_target, "PROBE_RETRY_DELAYS", (0, 0))

    target = move_mod.folder_target._FolderMoveTarget(
        env["db"], env["fid"], str(env["src"]), "trip", merge=True,
        remote=env["remote"], reject_tracked_ancestor=False,
        allow_tracked_merge=False, control=CancelledControl())
    target.transfer_dest = "/volume1/Photography/trip"
    with pytest.raises(JobCancelled):
        target.probe_destination()
    assert len(probes) == 1


def test_remote_move_creates_subpath_parents_before_rsync(remote_env, monkeypatch):
    """When the configured subpath has missing intermediate parents (e.g.
    "USA/2026" under /volume1/Photography), the move must ``mkdir -p`` the
    parent on the NAS before rsync runs. rsync creates the leaf folder
    itself but not intermediate parents, so without this the move fails
    with ``mkdir ... failed: No such file or directory`` for any subpath
    the user hasn't already pre-created.

    Verify the mkdir is called with the parent of the transfer destination
    and that it runs BEFORE the rsync transfer."""
    env = remote_env
    env["remote"]["ssh_dest_base"] = "/volume1/Photography/USA/2026"

    order = []

    def fake_mkdir(remote, path):
        order.append(("mkdir", path))
        return (True, "")

    def fake_rsync(*a, **k):
        order.append(("rsync", None))
        return (0, "", False)

    monkeypatch.setattr(move_mod.folder_target, "_remote_dir_exists", lambda r, p: False)
    monkeypatch.setattr(move_mod.folder_transfer, "_remote_mkdir_p", fake_mkdir)
    monkeypatch.setattr(move_mod.folder_transfer, "_run_rsync_streamed", fake_rsync)
    monkeypatch.setattr(move_mod.folder_transfer, "_remote_verify_complete",
                        lambda *a, **k: None)

    result = move_mod.move_folder(
        db=env["db"], folder_id=env["fid"], destination="",
        remote=env["remote"])

    assert result["moved"] == 2
    # mkdir was called with the configured subpath as the parent (not the
    # leaf "trip" folder — rsync handles that). And it ran BEFORE rsync, so
    # rsync never sees a missing parent.
    mkdir_calls = [p for kind, p in order if kind == "mkdir"]
    assert mkdir_calls == ["/volume1/Photography/USA/2026"]
    assert order.index(("mkdir", "/volume1/Photography/USA/2026")) < \
           order.index(("rsync", None))


def test_remote_move_refuses_when_mkdir_p_fails(remote_env, monkeypatch):
    """If the SSH mkdir -p fails (permission denied, broken connection,
    read-only share), the move must NOT proceed to rsync — otherwise rsync
    would fail with the same underlying error but in a noisier way, and the
    user wouldn't get a clear "fix permissions / pre-create the subpath"
    pointer. Source must remain intact."""
    env = remote_env

    called = {"rsync": False}

    def fake_rsync(*a, **k):
        called["rsync"] = True
        return (0, "", False)

    monkeypatch.setattr(move_mod.folder_target, "_remote_dir_exists", lambda r, p: False)
    monkeypatch.setattr(move_mod.folder_transfer, "_remote_mkdir_p",
                        lambda r, p: (False, "Permission denied"))
    monkeypatch.setattr(move_mod.folder_transfer, "_run_rsync_streamed", fake_rsync)

    result = move_mod.move_folder(
        db=env["db"], folder_id=env["fid"], destination="",
        remote=env["remote"])

    assert result["moved"] == 0
    assert any("Permission denied" in e for e in result["errors"])
    assert called["rsync"] is False
    assert (env["src"] / "a.nef").exists()


def test_remote_move_merge_skips_mkdir_p(remote_env, monkeypatch):
    """On merge/resume the leaf already exists, so the parent must too — the
    mkdir is unnecessary work over SSH on every retry. Verify it's skipped
    for merge moves (dest_exists=True)."""
    env = remote_env
    mkdir_calls = []

    def fake_mkdir(remote, path):
        mkdir_calls.append(path)
        return (True, "")

    monkeypatch.setattr(move_mod.folder_target, "_remote_dir_exists", lambda r, p: True)
    monkeypatch.setattr(move_mod.folder_transfer, "_remote_mkdir_p", fake_mkdir)
    monkeypatch.setattr(move_mod.folder_transfer, "_run_rsync_streamed",
                        lambda *a, **k: (0, "", False))
    monkeypatch.setattr(move_mod.folder_transfer, "_remote_verify_complete",
                        lambda *a, **k: None)

    move_mod.move_folder(
        db=env["db"], folder_id=env["fid"], destination="", merge=True,
        remote=env["remote"])

    assert mkdir_calls == []  # No mkdir on merge.


def test_remote_dir_exists_tri_state(monkeypatch):
    """_remote_dir_exists distinguishes exists / absent / probe-failed.

    test -d exits 0 if dir, 1 if not; ssh returns 255 on its own failure. Any
    return code outside {0, 1} or an OSError must collapse to None (the caller
    refuses), not to False (the caller would proceed without --ignore-existing
    on a real existing destination).
    """
    remote = {"host": "h", "user": "u", "port": 22, "ssh_key": ""}

    class FakeCompleted:
        def __init__(self, rc):
            self.returncode = rc

    monkeypatch.setattr(move_mod.remote.subprocess, "run",
                        lambda *a, **k: FakeCompleted(0))
    assert move_mod._remote_dir_exists(remote, "/p") is True

    monkeypatch.setattr(move_mod.remote.subprocess, "run",
                        lambda *a, **k: FakeCompleted(1))
    assert move_mod._remote_dir_exists(remote, "/p") is False

    # SSH-level failure (returncode 255).
    monkeypatch.setattr(move_mod.remote.subprocess, "run",
                        lambda *a, **k: FakeCompleted(255))
    assert move_mod._remote_dir_exists(remote, "/p") is None

    # subprocess raising (ssh binary missing, timeout, etc.).
    def boom(*a, **k):
        raise OSError("ssh: not found")
    monkeypatch.setattr(move_mod.remote.subprocess, "run", boom)
    assert move_mod._remote_dir_exists(remote, "/p") is None


@pytest.mark.parametrize("server_platform,commands", [
    ("darwin", ["brew install rsync"]),
    ("linux", ["sudo apt install rsync", "sudo dnf install rsync"]),
    ("win32", []),
])
def test_missing_local_rsync_offers_server_install_commands(monkeypatch, server_platform, commands):
    from types import SimpleNamespace

    monkeypatch.setattr(move_mod.remote.sys, "platform", server_platform)
    monkeypatch.setattr(move_mod.remote.subprocess, "run", lambda *a, **kw:
                        SimpleNamespace(returncode=0, stdout="vireo_ok\nWRITABLE\n", stderr=""))
    result = move_mod.test_remote_connection(
        {"host": "nas", "user": "me", "remote_path": "/photos", "ssh_bin": "ssh"}, "")
    assert result["ok"] is False
    assert result["ssh"] is True
    assert result["rsync_install_commands"] == commands
    for command in commands:
        assert command in result["message"]
    if server_platform == "darwin":
        assert "bundled with macOS" in result["message"]
        assert "automatically" in result["message"]
    else:
        assert "brew" not in result["message"]


def test_test_remote_connection_probes_remote_rsync(monkeypatch):
    """test_remote_connection must verify rsync is available on the REMOTE
    side, not just locally. SSH + writable remote_path + a local rsync_bin
    isn't enough on its own: rsync-over-SSH invokes a `--rsync-path` program
    on the remote, and on a Synology NAS that program is gated by DSM's
    "Enable rsync service" toggle. Without this probe the test reports
    "Connection OK" and the user only finds out at first move."""
    remote = {"host": "nas", "user": "me", "port": 22, "ssh_key": "",
              "remote_path": "/volume1/Photography"}

    class FakeCompleted:
        def __init__(self, rc=0, stdout="", stderr=""):
            self.returncode = rc
            self.stdout = stdout
            self.stderr = stderr

    # Three SSH commands run in order: echo probe, writable check, rsync
    # probe. A step counter lets the fake return the appropriate response.
    calls = {"n": 0}

    def fake_run_remote_rsync_missing(cmd, **kw):
        calls["n"] += 1
        if calls["n"] == 1:
            return FakeCompleted(0, "vireo_ok\n", "")
        if calls["n"] == 2:
            return FakeCompleted(0, "WRITABLE\n", "")
        # Remote rsync probe — simulate command-not-found (exit 127).
        return FakeCompleted(127, "", "rsync: command not found\n")

    monkeypatch.setattr(move_mod.remote.subprocess, "run",
                        fake_run_remote_rsync_missing)
    res = move_mod.test_remote_connection(remote, "/usr/bin/rsync")
    assert res["ssh"] is True
    assert res["remote_path_writable"] is True
    assert res["rsync_ok"] is True  # local rsync_bin was provided
    assert res["remote_rsync_ok"] is False
    assert res["ok"] is False
    assert "remote" in res["message"].lower()

    # Now stage the rsync probe to succeed — full green path.
    calls["n"] = 0

    def fake_run_all_ok(cmd, **kw):
        calls["n"] += 1
        if calls["n"] == 1:
            return FakeCompleted(0, "vireo_ok\n", "")
        if calls["n"] == 2:
            return FakeCompleted(0, "WRITABLE\n", "")
        return FakeCompleted(0, "rsync  version 3.2.7\n", "")

    monkeypatch.setattr(move_mod.remote.subprocess, "run", fake_run_all_ok)
    res = move_mod.test_remote_connection(remote, "/usr/bin/rsync")
    assert res["remote_rsync_ok"] is True
    assert res["ok"] is True


# --------------------------------------------------------------------------
# Remote df/du probes used by the pipeline's remote-archive storage preflight.
# --------------------------------------------------------------------------

class _FakeCompleted:
    def __init__(self, rc=0, stdout="", stderr=""):
        self.returncode = rc
        self.stdout = stdout
        self.stderr = stderr


_PROBE_REMOTE = {"host": "nas", "user": "me", "port": 22, "ssh_key": ""}


def test_remote_free_bytes_parses_posix_df(monkeypatch):
    df_out = (
        "Filesystem     1024-blocks      Used Available Capacity Mounted on\n"
        "/dev/vg1/lv        1000000    400000    600000      40% /volume1\n"
    )
    monkeypatch.setattr(move_mod.remote.subprocess, "run",
                        lambda *a, **k: _FakeCompleted(0, df_out))
    assert move_mod._remote_free_bytes(_PROBE_REMOTE, "/volume1/Photo") == \
        600000 * 1024


def test_remote_free_bytes_returns_none_on_failure(monkeypatch):
    """Probe failures must read as 'unknown' (None), never as a number —
    the caller skips the check instead of fabricating a verdict."""
    monkeypatch.setattr(move_mod.remote.subprocess, "run",
                        lambda *a, **k: _FakeCompleted(1, "", "df: not found"))
    assert move_mod._remote_free_bytes(_PROBE_REMOTE, "/p") is None

    monkeypatch.setattr(move_mod.remote.subprocess, "run",
                        lambda *a, **k: _FakeCompleted(0, "garbage\n"))
    assert move_mod._remote_free_bytes(_PROBE_REMOTE, "/p") is None

    def boom(*a, **k):
        raise OSError("ssh: not found")
    monkeypatch.setattr(move_mod.remote.subprocess, "run", boom)
    assert move_mod._remote_free_bytes(_PROBE_REMOTE, "/p") is None


def _flaky_rsync(results, calls):
    """A fake rsync that returns ``results`` in order and records its flags."""
    def fake_rsync(src_path, dest_spec, flags, total, cb, rsync_bin="rsync",
                   extra_args=None, **kw):
        calls.append(list(flags))
        return results[min(len(calls), len(results)) - 1]
    return fake_rsync


@pytest.fixture
def instant_retries(monkeypatch):
    monkeypatch.setattr(move_mod.folder_transfer, "REMOTE_COPY_RETRY_DELAYS",
                        (0, 0, 0))


DROPPED = (255, "Read from remote host nas: Operation timed out\n"
                "client_loop: send disconnect: Broken pipe", False)


def test_remote_move_resumes_after_dropped_connection(
        remote_env, monkeypatch, instant_retries):
    """A link that drops mid-copy is retried, keeping the files already
    copied, and the move finishes."""
    env = remote_env
    calls = []
    monkeypatch.setattr(move_mod.folder_target, "_remote_dir_exists", lambda r, p: False)
    monkeypatch.setattr(move_mod.folder_transfer, "_run_rsync_streamed",
                        _flaky_rsync([DROPPED, (0, "", False)], calls))
    monkeypatch.setattr(move_mod.folder_transfer, "_remote_verify_complete",
                        lambda *a, **k: None)

    result = move_mod.move_folder(
        db=env["db"], folder_id=env["fid"], destination="",
        remote=env["remote"])

    assert result["errors"] == []
    assert result["moved"] == 2
    assert len(calls) == 2
    assert "--ignore-existing" in calls[0]
    assert "--ignore-existing" in calls[1], (
        "the retry must keep complete destination files, not recopy them")


def test_remote_move_counts_copied_files_across_a_reconnect(
        remote_env, monkeypatch, instant_retries):
    """rsync's own count starts again at 1 after a reconnect, because it
    skips the files already copied. The progress count keeps the earlier
    run's files, so the job never shows fewer copied files than it has."""
    env = remote_env
    runs = []

    def fake_rsync(src_path, dest_spec, flags, total, cb, rsync_bin="rsync",
                   extra_args=None, **kw):
        runs.append(list(flags))
        if len(runs) == 1:
            cb(1, total, "a.nef", "Copying files")
            return DROPPED
        cb(1, total, "b.nef", "Copying files")
        return (0, "", False)

    monkeypatch.setattr(move_mod.folder_target, "_remote_dir_exists", lambda r, p: False)
    monkeypatch.setattr(move_mod.folder_transfer, "_run_rsync_streamed", fake_rsync)
    monkeypatch.setattr(move_mod.folder_transfer, "_remote_verify_complete",
                        lambda *a, **k: None)
    calls = []

    result = move_mod.move_folder(
        db=env["db"], folder_id=env["fid"], destination="",
        remote=env["remote"], progress_cb=lambda *a: calls.append(a))

    assert result["errors"] == []
    copy = [(cur, total) for cur, total, _, phase in calls if phase == "Copying files"]
    # The copy phase opens at 0 and closes at the total; b.nef in between
    # is the second run's first file.
    assert copy == [(0, 2), (1, 2), (2, 2), (2, 2)]
    reconnect = [cur for cur, _, _, phase in calls if phase.startswith("Connection to the NAS")]
    assert reconnect == [1], "the reconnect message keeps the files already copied"


def test_remote_move_gives_up_after_the_retries(
        remote_env, monkeypatch, instant_retries):
    env = remote_env
    calls = []
    monkeypatch.setattr(move_mod.folder_target, "_remote_dir_exists", lambda r, p: False)
    monkeypatch.setattr(move_mod.folder_transfer, "_run_rsync_streamed",
                        _flaky_rsync([(12, "connection unexpectedly closed", False)],
                                     calls))

    result = move_mod.move_folder(
        db=env["db"], folder_id=env["fid"], destination="",
        remote=env["remote"])

    assert len(calls) == 4
    assert result["moved"] == 0
    assert any("connection unexpectedly closed" in e for e in result["errors"])
    assert (env["src"] / "a.nef").exists()


@pytest.mark.parametrize("outcome", [
    (255, "me@nas: Permission denied (publickey).", False),
    (23, "some files could not be transferred", False),
    (0, "rsync stalled", True),
])
def test_remote_move_does_not_retry_other_failures(
        remote_env, monkeypatch, instant_retries, outcome):
    """A refused login, a partial-transfer error and a watchdog stall are
    not dropped connections; retrying them only delays the error."""
    env = remote_env
    calls = []
    monkeypatch.setattr(move_mod.folder_target, "_remote_dir_exists", lambda r, p: False)
    monkeypatch.setattr(move_mod.folder_transfer, "_run_rsync_streamed",
                        _flaky_rsync([outcome], calls))

    result = move_mod.move_folder(
        db=env["db"], folder_id=env["fid"], destination="",
        remote=env["remote"])

    assert len(calls) == 1
    assert result["moved"] == 0


def test_ssh_args_end_a_silent_connection():
    from move.remote import ssh_base_args

    args = ssh_base_args({"port": 22})

    assert "ServerAliveInterval=15" in args
    assert "ServerAliveCountMax=4" in args


def test_remote_move_keeps_originals_if_nas_copy_disappears_before_cleanup(remote_env, monkeypatch):
    env = remote_env
    monkeypatch.setattr(move_mod.folder_target, "_remote_dir_exists", lambda *args: False)
    monkeypatch.setattr(move_mod.folder_transfer, "_run_rsync_streamed", lambda *args, **kwargs: (0, "", False))
    checks = iter([None, ("b.nef", None)])
    monkeypatch.setattr(move_mod.folder_transfer, "_remote_verify_complete", lambda *args, **kwargs: next(checks))

    result = move_mod.move_folder(env["db"], env["fid"], "", remote=env["remote"])

    assert result["destination_changed"]
    assert "b.nef" in result["cleanup_error"]
    assert (env["src"] / "a.nef").read_bytes() == bytes(50)
    assert (env["src"] / "b.nef").read_bytes() == bytes(60)


@pytest.mark.parametrize("final_ok", [False, True])
def test_remote_analysis_requires_verified_bytes_each_request(remote_env, monkeypatch, final_ok):
    from analysis_moves import earlier, estimate, observe, reading
    from services import detection_store

    env = remote_env
    db = env["db"]
    pid = min(db.photos.get_ids())
    old = observe(env["src"] / "a.nef")
    detection_store.write_detection_batch(db, pid, "megadetector-v6", [
        {"box": {"x": .1, "y": .2, "w": .3, "h": .4}, "confidence": .9, "category": "animal"},
    ])
    # The source is a local disk; production only trusts a local root device.
    monkeypatch.setattr("move.analysis._local", lambda path, roots: True)
    monkeypatch.setattr(move_mod.folder_target, "_remote_dir_exists", lambda *a: False)
    monkeypatch.setattr(move_mod.folder_transfer, "_run_rsync_streamed", lambda *a, **k: (0, "", False))
    checks = iter([None, None if final_ok else ("a.nef", "mismatch")])
    monkeypatch.setattr(move_mod.folder_transfer, "_remote_verify_complete", lambda *a, **k: next(checks))
    result = move_mod.move_folder(db=db, folder_id=env["fid"], destination="", remote=env["remote"])
    path = env["tmp_path"] / "mount" / "trip" / "a.nef"
    assert not path.exists()
    if not final_ok:
        assert result["analysis_moves"]["unassociated"] == 1
        assert not db.moves_merge.analysis_moves([pid])[pid]["confirmed"]
        assert (env["src"] / "a.nef").exists()
        return
    assert result["analysis_moves"]["pending"] == 1
    assert estimate(db, [pid, pid])["bytes"] == 50
    with pytest.raises(OSError), reading(db, pid, str(path), verify=True):
        pytest.fail("Missing share was treated as a match")
    path.parent.mkdir(parents=True)
    path.write_bytes(bytes(50))
    stats = {}
    with reading(db, pid, str(path)) as proof:
        assert proof is None
    with reading(db, pid, str(path), verify=True, stats=stats) as proof:
        snapshot = proof.snapshot
        assert snapshot.read_bytes() == bytes(50)
        with reading(db, pid, str(path), verify=True, stats=stats):
            assert earlier(observe(path)) == (old,)
    assert stats == {"reads": 1, "bytes": 50}
    assert not snapshot.exists()
    path.write_bytes(b"!" * 50)
    with pytest.raises(ValueError, match="differs"), reading(db, pid, str(path), verify=True):
        pytest.fail("Size alone authorized reuse")
