"""Add Vireo's MCP server to Claude Desktop's own configuration file.

Claude Desktop reads its MCP servers from ``claude_desktop_config.json``
(``mcpServers``), in its application-support folder on macOS and under
``%APPDATA%`` on Windows; it has no Linux build. The file belongs to Claude
Desktop and holds the user's other servers and preferences, so this module:

- changes only Vireo's entry in ``mcpServers`` (named by ``mcp_server.SERVER_NAME``,
  passed in) and keeps every other key, in its order;
- never writes a file it cannot parse as a JSON object, and says why;
- copies the file to ``claude_desktop_config.json.vireo-backup`` before each
  change, so the user can put the previous version back;
- writes through a temporary file and a rename, and only if the file still
  holds the bytes it read, so an edit Claude Desktop makes at the same moment
  is never overwritten.

``status`` reports what the file says, which is all Vireo can see: an entry
in the file means Claude Desktop starts Vireo's server the next time it
starts, not that a running Claude Desktop has loaded it.
"""

from __future__ import annotations

import json
import os
import shutil
import tempfile
from dataclasses import dataclass
from pathlib import Path

from file_replace import replace_file
from services.service_types import JsonDict

CONFIG_NAME = "claude_desktop_config.json"
BACKUP_SUFFIX = ".vireo-backup"

# ``state`` values reported to Settings.
UNSUPPORTED = "unsupported"  # no Claude Desktop build for this platform
NOT_FOUND = "not_found"  # Claude Desktop's folder does not exist
NOT_ADDED = "not_added"  # the file has no Vireo entry
ADDED = "added"  # the file starts this Vireo installation
DIFFERENT = "different"  # the file's Vireo entry starts another command
UNREADABLE = "unreadable"  # the file is not a JSON object Vireo can edit


class ClaudeDesktopConfigError(Exception):
    """A change that was refused; ``message`` is shown to the user."""

    def __init__(self, message: str, *, state: str) -> None:
        super().__init__(message)
        self.message = message
        self.state = state


@dataclass(frozen=True)
class _Snapshot:
    """The file's bytes as read, and the object they parse to."""

    raw: bytes | None  # None when the file does not exist
    data: JsonDict


def default_config_path(
    platform: str, home: Path, environ: dict[str, str],
) -> Path | None:
    """Where Claude Desktop keeps its configuration, or None if it has no build here."""
    if platform == "darwin":
        return home / "Library" / "Application Support" / "Claude" / CONFIG_NAME
    if platform == "win32":
        appdata = environ.get("APPDATA")
        base = Path(appdata) if appdata else home / "AppData" / "Roaming"
        return base / "Claude" / CONFIG_NAME
    return None


def _mac_app_installed(home: Path) -> bool:
    return any(
        (root / "Claude.app").is_dir()
        for root in (Path("/Applications"), home / "Applications")
    )


class ClaudeDesktopConfig:
    """Read and change the Vireo entry in one Claude Desktop configuration file."""

    def __init__(
        self, path: Path | None, server_name: str, *, app_installed: bool = False,
    ) -> None:
        """``app_installed`` says Claude Desktop is installed even if its folder is not there yet."""
        self.path = path
        self.server_name = server_name
        self.app_installed = app_installed

    @classmethod
    def for_this_computer(cls, platform: str, server_name: str) -> ClaudeDesktopConfig:
        home = Path.home()
        path = default_config_path(platform, home, dict(os.environ))
        installed = platform == "darwin" and _mac_app_installed(home)
        return cls(path, server_name, app_installed=installed)

    @property
    def backup_path(self) -> Path | None:
        return None if self.path is None else self.path.with_name(CONFIG_NAME + BACKUP_SUFFIX)

    def _found(self) -> bool:
        return self.path is not None and (self.path.parent.is_dir() or self.app_installed)

    def _read(self) -> _Snapshot:
        assert self.path is not None
        try:
            raw = self.path.read_bytes()
        except FileNotFoundError:
            return _Snapshot(None, {})
        except OSError as exc:
            raise ClaudeDesktopConfigError(
                f"Vireo could not open Claude Desktop's settings file ({exc.strerror or exc}).",
                state=UNREADABLE,
            ) from exc
        if not raw.strip():
            return _Snapshot(raw, {})
        try:
            data = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ClaudeDesktopConfigError(
                "Claude Desktop's settings file is not valid JSON, so Vireo left it unchanged.",
                state=UNREADABLE,
            ) from exc
        if not isinstance(data, dict):
            raise ClaudeDesktopConfigError(
                "Claude Desktop's settings file does not hold a JSON object, so Vireo left it unchanged.",
                state=UNREADABLE,
            )
        servers = data.get("mcpServers")
        if servers is not None and not isinstance(servers, dict):
            raise ClaudeDesktopConfigError(
                "The mcpServers setting in Claude Desktop's settings file is not a JSON object, "
                "so Vireo left the file unchanged.",
                state=UNREADABLE,
            )
        return _Snapshot(raw, data)

    def _report(self, state: str, entry: JsonDict | None, message: str = "") -> JsonDict:
        return {
            "state": state,
            "config_path": str(self.path) if self.path else None,
            "backup_path": str(self.backup_path) if self.backup_path else None,
            "entry": entry,
            "message": message,
        }

    def status(self, wanted: JsonDict) -> JsonDict:
        """What the file says about Vireo, compared with ``wanted`` (this install's entry)."""
        if self.path is None:
            return self._report(UNSUPPORTED, None)
        if not self._found():
            return self._report(NOT_FOUND, None)
        try:
            snapshot = self._read()
        except ClaudeDesktopConfigError as exc:
            return self._report(exc.state, None, exc.message)
        entry = (snapshot.data.get("mcpServers") or {}).get(self.server_name)
        if entry is None:
            return self._report(NOT_ADDED, None)
        return self._report(ADDED if entry == wanted else DIFFERENT, entry)

    def add(self, wanted: JsonDict) -> JsonDict:
        """Make the file's Vireo entry ``wanted``; raises ``ClaudeDesktopConfigError``."""
        self._require_found()
        snapshot = self._read()
        data = dict(snapshot.data)
        servers = dict(data.get("mcpServers") or {})
        if servers.get(self.server_name) == wanted:
            return {**self.status(wanted), "changed": False, "backed_up": False}
        servers[self.server_name] = wanted
        data["mcpServers"] = servers
        backed_up = self._write(snapshot, data)
        return {**self.status(wanted), "changed": True, "backed_up": backed_up}

    def remove(self, wanted: JsonDict) -> JsonDict:
        """Take the Vireo entry out of the file; raises ``ClaudeDesktopConfigError``."""
        self._require_found()
        snapshot = self._read()
        servers = dict(snapshot.data.get("mcpServers") or {})
        if self.server_name not in servers:
            return {**self.status(wanted), "changed": False, "backed_up": False}
        del servers[self.server_name]
        data = dict(snapshot.data)
        data["mcpServers"] = servers
        backed_up = self._write(snapshot, data)
        return {**self.status(wanted), "changed": True, "backed_up": backed_up}

    def _require_found(self) -> None:
        if self.path is None:
            raise ClaudeDesktopConfigError(
                "Claude Desktop is not available for this operating system.", state=UNSUPPORTED)
        if not self._found():
            raise ClaudeDesktopConfigError(
                "Vireo could not find Claude Desktop on this computer. If it is installed, "
                "open it once, then try again.",
                state=NOT_FOUND,
            )

    def _write(self, snapshot: _Snapshot, data: JsonDict) -> bool:
        """Back up the file, then replace it with ``data`` if nobody changed it meanwhile.

        Returns whether a backup was written (there is none for a new file).
        """
        assert self.path is not None and self.backup_path is not None
        payload = (json.dumps(data, indent=2, ensure_ascii=False) + "\n").encode("utf-8")
        self.path.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp_name = tempfile.mkstemp(prefix=".vireo-", suffix=".json", dir=self.path.parent)
        try:
            with os.fdopen(fd, "wb") as tmp:
                tmp.write(payload)
            if snapshot.raw is not None:
                shutil.copymode(self.path, tmp_name)
            self._check_unchanged(snapshot)
            if snapshot.raw is not None:
                # The backup holds exactly the bytes Vireo read and edited, so
                # an edit saved while it is written is not half-captured in it.
                self.backup_path.write_bytes(snapshot.raw)
                shutil.copymode(tmp_name, self.backup_path)
            # Check again after the backup and before every replace attempt
            # (Windows retries a locked file), so a save made in the meantime
            # is refused rather than overwritten. A save landing between the
            # last check and the rename itself cannot be detected without a
            # lock Claude Desktop does not take.
            replace_file(
                tmp_name, self.path, before_attempt=lambda: self._check_unchanged(snapshot))
            return snapshot.raw is not None
        except OSError as exc:
            raise ClaudeDesktopConfigError(
                f"Vireo could not save Claude Desktop's settings file ({exc.strerror or exc}). "
                "Nothing was changed.",
                state=UNREADABLE,
            ) from exc
        finally:
            if os.path.exists(tmp_name):
                os.unlink(tmp_name)

    def _check_unchanged(self, snapshot: _Snapshot) -> None:
        if self._current_bytes() != snapshot.raw:
            raise ClaudeDesktopConfigError(
                "Claude Desktop's settings file changed while Vireo was editing it, "
                "so Vireo left it unchanged. Try again.",
                state=UNREADABLE,
            )

    def _current_bytes(self) -> bytes | None:
        assert self.path is not None
        try:
            return self.path.read_bytes()
        except FileNotFoundError:
            return None
