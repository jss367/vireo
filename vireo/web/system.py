"""System endpoints: health and version, shutdown, diagnostics, OS integration.

The health and version probes are dependency-free so the desktop shell can
poll them during startup. The rest are the app-wide admin and status routes:
``/api/shutdown`` (and the token-gated ``/api/v1/shutdown``), the desktop
shell's ``/api/v1/update-readiness`` restart check, first-launch
``/api/setup/complete``, ``/api/system/*`` runtime info and the ExifTool
install and status checks, ``/api/scan/status`` dashboard counts, the server
log stream and issue reporting, mounted-volume listing, the recent
destinations history, and revealing a photo or folder in the OS file manager.
"""

from __future__ import annotations

import json
import logging
import os
import queue
import sqlite3
import subprocess
import sys
import threading
from collections.abc import Callable, Iterator
from datetime import UTC
from importlib.metadata import PackageNotFoundError
from importlib.metadata import version as package_version
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

import config as cfg
from config import read_raw_config_file, settings_write_lock
from flask import Blueprint, Response, jsonify, request
from job_runner.history import JobHistoryUnavailable
from proc import no_window_kwargs
from runtime_warnings import runtime_execution_info
from services.claude_desktop import ClaudeDesktopConfig, ClaudeDesktopConfigError
from services.same_shot_duplicates import is_duplicate_review_member
from services.system_health import catalog_health, disk_health
from services.troubleshooting import TroubleshootingCases, describe_job
from services.update_readiness import restart_readiness

if TYPE_CHECKING:
    from db import Database
    from flask.typing import ResponseReturnValue
    from jobs import LogBroadcaster
    from services.service_types import ErrorResponse, JsonDict, JsonError
    from web.web_types import AppConfig, GetDb, GetRunner

log = logging.getLogger(__name__)

# Serializes Windows SetErrorMode calls. SetErrorMode is process-wide, so
# concurrent /api/volumes requests could otherwise interleave save/restore
# and leave the process in the wrong mode mid-probe.
_WIN_ERROR_MODE_LOCK = threading.Lock()


def _application_version() -> str:
    """Read packaged release metadata, or resolve the source installation's version."""
    # Frozen builds ship the release's synchronized manifest at the extraction
    # root. Prefer it to distribution metadata, which can be absent or stale
    # in the build environment. This also backs startup's runtime.json write.
    bundle_root = getattr(sys, "_MEIPASS", None)
    if bundle_root is not None:
        pyproject = Path(bundle_root) / "pyproject.toml"
    else:
        # Corrupt installed metadata can raise arbitrary parser errors. Neither
        # this probe nor startup should abort when the manifest still answers.
        try:
            return package_version("vireo")
        except PackageNotFoundError:
            pass
        except Exception:  # broad: corrupt package metadata can raise anything; pyproject.toml still answers
            log.warning(
                "Reading installed 'vireo' package metadata failed; "
                "falling back to pyproject.toml",
                exc_info=True,
            )
        pyproject = Path(__file__).resolve().parents[2] / "pyproject.toml"
    import tomllib

    try:
        with pyproject.open("rb") as handle:
            return tomllib.load(handle)["project"]["version"]
    except (OSError, KeyError, TypeError, ValueError):
        return "0.0.0"


def _application_build_commit() -> str | None:
    """Identify this bundle, never a nearby checkout when running frozen."""
    bundle_root = getattr(sys, "_MEIPASS", None)
    try:
        if bundle_root is not None:
            commit = (Path(bundle_root) / "build-commit.txt").read_text().strip()
        else:
            repo_root = Path(__file__).resolve().parents[2]
            # Source archives nested in another repository must not borrow its SHA.
            if not (repo_root / ".git").exists():
                return None
            result = subprocess.run(
                ["git", "rev-parse", "HEAD"],
                cwd=repo_root,
                capture_output=True, text=True, check=True, timeout=2,
                **no_window_kwargs(),
            )
            commit = result.stdout.strip()
    except (OSError, UnicodeError, subprocess.SubprocessError):
        return None
    if len(commit) == 40 and all(c in "0123456789abcdef" for c in commit):
        return commit
    return None


def _paired_jpeg(photo: sqlite3.Row) -> str | None:
    """Only a cataloged JPEG next to its RAW can be revealed as a companion."""
    from image_loader import RAW_EXTENSIONS

    name = photo["companion_path"]
    if (not name or os.path.basename(name) != name or os.path.splitext(name)[1].lower() not in {".jpg", ".jpeg"}
            or os.path.splitext(photo["filename"])[1].lower() not in RAW_EXTENSIONS):
        return None
    return name


def _launch_reveal(path: str, is_folder: bool) -> tuple[subprocess.CompletedProcess[str] | None, str | None]:
    """Run the platform's reveal command for ``path``.

    Returns ``(proc, None)``, or ``(None, reason)`` when a preflight finds
    the target missing. Launch failures raise as ``subprocess.run`` does.
    """
    if sys.platform == "darwin":
        # "open -R <dir>" reveals the folder inside its parent; that's
        # the right behavior for folder reveals too, consistent with
        # how Finder treats folder-targeted reveal.
        proc = subprocess.run(
            ["open", "-R", "--", path],
            timeout=5,
            check=False,
            capture_output=True,
            text=True,
            **no_window_kwargs(),
        )
    elif sys.platform.startswith("win"):
        # explorer.exe's exit status is not a reliable success signal
        # (see the returncode check in api_files_reveal), so a stale catalog
        # entry whose path no longer exists would otherwise silently
        # return ok=True and produce a bogus "Revealed in File
        # Explorer" toast. Preflight the target path so those cases
        # surface as failures instead.
        if is_folder:
            if not os.path.isdir(path):
                return None, "folder not found"
            # Open the folder itself so the user sees its contents.
            proc = subprocess.run(
                ["explorer", path],
                timeout=5,
                check=False,
                capture_output=True,
                text=True,
                **no_window_kwargs(),
            )
        else:
            if not os.path.isfile(path):
                return None, "photo file not found"
            proc = subprocess.run(
                ["explorer", f"/select,{path}"],
                timeout=5,
                check=False,
                capture_output=True,
                text=True,
                **no_window_kwargs(),
            )
    else:
        # xdg-open on a file has inconsistent behavior across desktops
        # (some open the image viewer, not the file manager), so for
        # photo reveals we open the parent directory instead. Passing
        # a directory to xdg-open opens the folder in the file manager,
        # which is exactly what we want for folder reveals.
        #
        # Because photo reveals target the parent directory rather than
        # the file itself, xdg-open will happily succeed for a stale
        # catalog entry whose folder still exists but whose photo has
        # been deleted or moved — the user gets a "revealed" toast even
        # though nothing is selected. Verify the photo file exists first
        # so those cases surface as failures instead of false successes.
        if not is_folder and not os.path.isfile(path):
            return None, "photo file not found"
        target = path if is_folder else (os.path.dirname(path) or path)
        # xdg-open doesn't honor `--`; abspath guarantees a leading `/`
        # so a crafted leading-dash path can't be parsed as a flag.
        target = os.path.abspath(target)
        proc = subprocess.run(
            ["xdg-open", target],
            timeout=5,
            check=False,
            capture_output=True,
            text=True,
            **no_window_kwargs(),
        )
    return proc, None


def _issue_report_app_state(get_db: GetDb) -> tuple[Database | None, str, int, int, int]:
    """``(db, ws_name, folder_count, photo_count, pred_count)`` for a report.

    ``db`` is None when the catalog could not be opened at all.
    """
    db = None
    try:
        db = get_db()
        ws_id = db.catalog_key
        ws = db.catalog_settings.get(ws_id) if ws_id is not None else None
        ws_name = ws["name"] if ws else "unknown"
        folder_count = db.folders.count_all()
        photo_count = db.photos.count_all()
        # Count predictions for photos in the library.
        pred_count = db.predictions.count_in_workspace()
    except Exception:
        # broad: issue reports are how users report a degraded catalog; collect
        # what we can and keep going.
        log.warning("Could not read catalog state for issue report", exc_info=True)
        ws_name = "unknown"
        folder_count = photo_count = pred_count = 0
    return db, ws_name, folder_count, photo_count, pred_count


# ``obj`` is any JSON value, and the result has the same shape.
def _redact(obj: Any) -> Any:
    """Replace secret- and path-named values in nested dicts and lists."""
    if isinstance(obj, dict):
        out = {}
        for k, v in obj.items():
            key = k.lower()
            if any(s in key for s in ("token", "secret", "password")) or key.endswith("_key"):
                out[k] = "[REDACTED]"
            elif any(s in key for s in ("path", "root", "_bin", "directory", "editor")):
                out[k] = "[REDACTED_PATH]" if v else v
            else:
                out[k] = _redact(v)
        return out
    if isinstance(obj, list):
        return [_redact(item) for item in obj]
    return obj


def _redact_issue_report_config(config_values: JsonDict) -> JsonDict:
    """The config with secrets, paths and free-form strings replaced."""
    import config_schema

    # Config strings are kept only where the value is one of a fixed set
    # of identifiers *the schema allows for that key*. Every other string
    # (NAS hosts and user names in remote_targets, recent import
    # destinations, output folders, quick filter labels, and any key
    # added later) is replaced: matching key names for secrets and paths
    # let those through whenever a new key was named differently. An
    # arbitrary string stored for an enum key by an older unvalidated
    # write path must NOT slip through on the key name alone.
    enum_allowlist: dict[str, frozenset[str]] = {}
    for key, spec in config_schema.SCHEMA.items():
        if spec["type"] == "enum":
            enum_allowlist[key] = frozenset(spec["enum"])
        elif spec["type"] == "list_string" and "items_enum" in spec:
            enum_allowlist[key] = frozenset(spec["items_enum"])

    # ``obj`` is any JSON value, and the result has the same shape.
    def _redact_config(obj: Any, dotted: str = "") -> Any:
        if isinstance(obj, dict):
            out = {}
            for k, v in obj.items():
                key = str(k).lower()
                child = f"{dotted}.{k}" if dotted else str(k)
                if any(s in key for s in ("token", "secret", "password")) or key.endswith("_key"):
                    out[k] = "[REDACTED]"
                elif any(s in key for s in ("path", "root", "_bin", "directory", "editor")):
                    out[k] = "[REDACTED_PATH]" if v else v
                else:
                    out[k] = _redact_config(v, child)
            return out
        if isinstance(obj, list):
            return [_redact_config(item, dotted) for item in obj]
        if isinstance(obj, str) and obj:
            if dotted.startswith("keyboard_shortcuts."):
                return obj
            allowed = enum_allowlist.get(dotted)
            if allowed is not None and obj in allowed:
                return obj
            return "[REDACTED]"
        return obj

    return _redact_config(config_values)


def _issue_report_private_values(db: Database | None) -> tuple[list[str], Callable[[Any], Any]]:
    """``(private_paths, sanitize)``: catalog roots and their scrubber."""
    # Exact catalog roots are private and can also appear in logs. Issue
    # reports retain the diagnostic message while replacing those values;
    # the user can paste a path into the description when it is relevant.
    private_paths: list[str] = []
    if db is not None:
        try:
            private_paths = [
                row["path"] for row in db.folders.all_rows() if row["path"]
            ]
        except sqlite3.Error:
            log.warning(
                "Could not read folder paths; issue report will not redact catalog roots",
                exc_info=True,
            )

    def _sanitize_text(value: str) -> str:
        text = str(value)
        for private_path in sorted(private_paths, key=len, reverse=True):
            text = text.replace(private_path, "[PHOTO_PATH]")
        home = os.path.expanduser("~")
        if home:
            text = text.replace(home, "~")
        return text

    # ``value`` is any JSON value, and the result has the same shape.
    def _sanitize_private_values(value: Any) -> Any:
        if isinstance(value, dict):
            return {key: _sanitize_private_values(item) for key, item in value.items()}
        if isinstance(value, list):
            return [_sanitize_private_values(item) for item in value]
        if isinstance(value, str):
            return _sanitize_text(value)
        return value

    return private_paths, _sanitize_private_values


def _desktop_log_path() -> Path:
    """Match Tauri's app_log_dir for com.vireo.app."""
    if sys.platform == "darwin":
        return Path.home() / "Library/Logs/com.vireo.app/Vireo.log"
    if sys.platform == "win32":
        local_data = os.environ.get("LOCALAPPDATA") or Path.home() / "AppData/Local"
    else:
        local_data = os.environ.get("XDG_DATA_HOME") or Path.home() / ".local/share"
    return Path(local_data) / "com.vireo.app/logs/Vireo.log"


def _recent_desktop_logs() -> list[str]:
    """Read up to 200 complete lines from the last 32 KiB of the desktop log."""
    limit = 32 * 1024
    try:
        with _desktop_log_path().open("rb") as handle:
            size = handle.seek(0, os.SEEK_END)
            start = max(0, size - limit)
            # Inspect the preceding byte so a line starting at the boundary
            # survives, but a partial path or message is never included.
            handle.seek(max(0, start - 1))
            tail = handle.read(limit + 1)
    except OSError:
        return []
    if start:
        tail = tail.partition(b"\n")[2]
    return tail.decode("utf-8", errors="replace").splitlines()[-200:]


def _issue_report_platform(private_paths: list[str]) -> tuple[list[str], JsonDict, JsonDict]:
    """``(filesystems, support_info, execution_info)`` for a report."""
    import config as cfg

    try:
        from platform_support import filesystem_type, platform_support_info

        filesystems = sorted({
            kind for path in private_paths
            if (kind := filesystem_type(path))
        })
        support_info = _redact(platform_support_info(cfg.load()))
    except Exception:  # broad: diagnostics only; a failed probe must not block the issue report
        log.warning("Could not collect platform support info for issue report", exc_info=True)
        filesystems = []
        support_info = {}
    execution_info: JsonDict = {}
    try:
        execution_info = runtime_execution_info()
    except Exception:  # broad: inference runtimes raise undocumented errors; the report goes out without them
        log.warning("Could not collect inference runtime info for issue report", exc_info=True)
    return filesystems, support_info, execution_info


def create_system_blueprint(
    get_db: GetDb,
    json_error: JsonError,
    get_runner: GetRunner,
    db_path: str,
    config: AppConfig,
    *,
    get_log_broadcaster: Callable[[], LogBroadcaster],
) -> Blueprint:
    """Build the system blueprint.

    ``config`` is the Flask app's config mapping (``THUMB_CACHE_DIR``), read
    when a request runs rather than when the app is built; ``db_path`` is the
    catalog file whose size ``/api/scan/status`` reports. ``get_runner`` and
    ``get_log_broadcaster`` return the app's ``JobRunner`` and
    ``LogBroadcaster`` (``app._job_runner`` / ``app._log_broadcaster``),
    looked up per request. ``/api/setup/complete`` and
    ``/api/recent-destinations`` read-modify-write the settings file through
    ``config.read_raw_config_file`` under ``config.settings_write_lock``.

    The shutdown endpoints are exempt from ``create_app``'s library mutation
    reservation by their blueprint-qualified names (``system.api_shutdown``,
    ``system.api_v1_shutdown``).
    """
    blueprint = Blueprint("system", __name__)

    cases = TroubleshootingCases()

    @blueprint.post("/api/jobs/<job_id>/troubleshoot")
    def preview_troubleshooting(job_id: str) -> ResponseReturnValue:
        import platform

        runner = get_runner()
        job = runner.get(job_id)
        if job is None:
            try:
                history = runner.get_history(get_db(), limit=1, job_id=job_id)
            except JobHistoryUnavailable:
                return json_error("Job history is unavailable. Try again later.", 503)
            if not history:
                return json_error("Job no longer available.", 404)
            job = history[0]
        if job.get("status") != "failed" and not (
            job.get("status") == "completed" and job.get("coverage_incomplete")
        ):
            return json_error("This job is no longer failed or incomplete.", 409)
        snapshot = describe_job(job, _application_version(), platform.system())
        return jsonify(case_id=cases.add(snapshot), **snapshot)

    @blueprint.get("/api/v1/troubleshooting/<case_id>")
    def troubleshooting_case(case_id: str) -> ResponseReturnValue:
        snapshot = cases.get(case_id)
        if snapshot is None:
            return json_error("Case unavailable. Open Troubleshoot again in Vireo Jobs.", 404)
        response = jsonify(snapshot)
        response.cache_control.no_store = True
        return response

    @blueprint.get("/api/health")
    def health() -> ResponseReturnValue:
        return jsonify({"status": "ok"})

    @blueprint.get("/api/v1/health")
    def stable_health() -> ResponseReturnValue:
        # The marker lets the native single-instance probe distinguish Vireo
        # from an unrelated service that happens to reuse a stale port.
        from runtime import SERVICE_MARKER

        return jsonify({"service": SERVICE_MARKER, "status": "ok"})

    @blueprint.get("/api/system/catalog-health")
    def api_catalog_health() -> ResponseReturnValue:
        return jsonify(status=catalog_health(db_path))

    @blueprint.get("/api/system/disk-health")
    def api_disk_health() -> ResponseReturnValue:
        from models import DEFAULT_MODELS_DIR

        return jsonify(disk_health(db_path, config["THUMB_CACHE_DIR"], DEFAULT_MODELS_DIR))

    @blueprint.get("/api/version")
    @blueprint.get("/api/v1/version")
    def version() -> ResponseReturnValue:
        return jsonify({
            "version": _application_version(),
            "build_commit": _application_build_commit(),
        })

    @blueprint.get("/api/v1/update-readiness")
    def update_readiness() -> ResponseReturnValue:
        # The desktop shell polls this, with the runtime token, while it
        # waits to restart for an update.
        return jsonify(restart_readiness(get_runner().list_jobs()))

    @blueprint.route("/api/v1/shutdown", methods=["POST"])
    def api_v1_shutdown() -> ResponseReturnValue:
        import signal
        import threading

        def _shutdown() -> None:
            os.kill(os.getpid(), signal.SIGTERM)

        threading.Timer(0.5, _shutdown).start()
        return jsonify({"status": "shutting_down"})

    @blueprint.route("/api/shutdown", methods=["POST"])
    def api_shutdown() -> ResponseReturnValue:
        # Require a non-simple header to block cross-site POSTs.
        # Browsers won't send custom headers cross-origin without a CORS
        # preflight, and we don't serve permissive CORS headers, so a
        # malicious page cannot trigger this endpoint.
        if not request.headers.get("X-Vireo-Shutdown"):
            return json_error("Missing X-Vireo-Shutdown header", 403)

        import signal
        import threading

        def _shutdown() -> None:
            os.kill(os.getpid(), signal.SIGTERM)

        threading.Timer(0.5, _shutdown).start()
        return jsonify({"status": "shutting_down"})

    @blueprint.route("/api/setup/complete", methods=["POST"])
    def api_setup_complete() -> ResponseReturnValue:
        """Mark first-launch setup as done (called after download or skip)."""
        # Lock + raw read-modify-write so a concurrent settings PATCH isn't
        # reverted and we don't pin every DEFAULTS value into the user's
        # file (see api_pipeline_save_grouping_defaults).
        with settings_write_lock:
            raw = read_raw_config_file()
            raw["setup_complete"] = True
            cfg.save(raw)
        return jsonify({"ok": True})

    @blueprint.get("/api/photos/<int:photo_id>/reveal-targets")
    def photo_reveal_targets(photo_id: int) -> ResponseReturnValue:
        db = get_db()
        photo = db.photos.get(photo_id, verify_workspace=True)
        if not photo:
            return json_error("photo not found", 404)
        response = jsonify(paired_jpeg=bool(_paired_jpeg(photo)), jpeg_export=db.photo_exports.latest_jpeg_id(photo_id))
        response.headers["Cache-Control"] = "no-store"
        return response

    def _reveal_target(body: JsonDict) -> tuple[str, bool, ErrorResponse | Response | None]:
        """``(path, is_folder, None)`` for a reveal body, or ``("", False, error)``."""
        pid_raw = body.get("photo_id")
        # JSON values: int() rejects anything unusable.
        fid_raw: Any = body.get("folder_id")

        if pid_raw is None and fid_raw is None:
            return "", False, json_error("photo_id or folder_id required")

        db = get_db()
        is_folder = False
        path = ""

        if pid_raw is not None:
            try:
                pid_int = int(pid_raw)
            except (TypeError, ValueError):
                return "", False, json_error("photo_id must be an integer")
            # Duplicate results are library-wide. Match their thumbnail
            # membership guard without allowing arbitrary hidden photos.
            duplicate_scope = body.get("scope") == "duplicates"
            if duplicate_scope and not is_duplicate_review_member(db, pid_int, get_runner().list_jobs):
                return "", False, json_error("photo not found", 404)
            photo = db.photos.get(pid_int, verify_workspace=not duplicate_scope)
            if not photo:
                return "", False, json_error("photo not found", 404)
            folder_row = db.folders.get(photo["folder_id"])
            folder_path = folder_row["path"] if folder_row else ""
            if not folder_path or not photo["filename"]:
                return "", False, jsonify({"ok": False, "reason": "no path"})
            filename = photo["filename"]
            if body.get("target") == "paired_jpeg":
                filename = _paired_jpeg(photo)
                if not filename or duplicate_scope:
                    return "", False, json_error("No paired JPEG for this photo", 404)
            elif "target" in body:
                return "", False, json_error("Unknown photo reveal target")
            path = os.path.join(folder_path, filename)
        else:
            try:
                fid_int = int(fid_raw)
            except (TypeError, ValueError):
                return "", False, json_error("folder_id must be an integer")
            folder = db.folders.get(fid_int)
            if not folder:
                return "", False, json_error("folder not found", 404)
            # Reject reveal for folders not linked to the library,
            # matching the photo branch's verify_workspace gate.
            if fid_int not in db.workspace_folders.visible_ids(db.catalog_key, [fid_int]):
                return "", False, json_error("folder not found", 404)
            folder_path = folder["path"]
            if not folder_path:
                return "", False, jsonify({"ok": False, "reason": "no path"})
            path = folder_path
            is_folder = True
        return path, is_folder, None

    @blueprint.route("/api/files/reveal", methods=["POST"])
    def api_files_reveal() -> ResponseReturnValue:
        """Reveal a photo or folder in the OS file manager.

        Body: {"photo_id": <int>} OR {"folder_id": <int>}
        Use "target": "paired_jpeg" with a photo ID to reveal its JPEG companion.
        Photo requests with "scope": "duplicates" use catalog-wide duplicate
        membership instead of library visibility, like duplicate thumbnails.

        Photo reveals select the file in its parent directory (macOS ``open
        -R``, Windows ``explorer /select,``, Linux ``xdg-open <parent dir>``).
        Folder reveals open the folder itself (macOS ``open -R <dir>``,
        Windows ``explorer <dir>``, Linux ``xdg-open <dir>``) — this differs
        from the photo case on Windows where we deliberately skip ``/select,``
        so the user sees the folder's contents rather than its parent.

        Returns: {"ok": True} on success; {"ok": False, "reason": "..."} if
        the subprocess failed to launch; 404 if the id is unknown; 400 if
        neither id was provided or either is malformed.
        """
        body = request.get_json(silent=True) or {}
        path, is_folder, error = _reveal_target(body)
        if error is not None:
            return error

        try:
            proc, missing = _launch_reveal(path, is_folder)
            if missing is not None:
                return jsonify({"ok": False, "reason": missing})
            # _launch_reveal returns the process whenever nothing is missing.
            proc = cast("subprocess.CompletedProcess[str]", proc)
            # explorer.exe's exit status is not a reliable success signal:
            # `explorer /select,<path>` (and `explorer <folder>`) routinely
            # return 1 even when File Explorer opens correctly, with nothing
            # useful on stdout/stderr. Skipping the returncode check on Windows
            # avoids reporting "reveal failed" for reveals that actually worked.
            if not sys.platform.startswith("win") and proc.returncode != 0:
                reason = (proc.stderr or proc.stdout or "").strip()
                if not reason:
                    reason = f"reveal command exited {proc.returncode}"
                return jsonify({"ok": False, "reason": reason})
        except (FileNotFoundError, subprocess.TimeoutExpired, OSError) as exc:
            return jsonify({"ok": False, "reason": str(exc)})
        return jsonify({"ok": True})

    @blueprint.route("/api/system/install-exiftool", methods=["POST"])
    def api_install_exiftool() -> ResponseReturnValue:
        """Install ExifTool where Vireo can safely automate installation."""
        import subprocess

        from metadata import (
            clear_exiftool_cache,
            exiftool_ships_with_vireo,
            exiftool_status,
            find_homebrew,
        )

        # Reprobe: a broken bundled copy may have cached True previously,
        # or the caller may be retrying after a failed install.
        clear_exiftool_cache()
        status = exiftool_status()
        if status["available"]:
            return jsonify({"success": True, "message": "exiftool is already installed"})

        if sys.platform.startswith("win"):
            return jsonify({
                "success": False,
                "error": (
                    "The Windows desktop build includes ExifTool. Repair or reinstall "
                    "Vireo if the bundled copy is unavailable."
                ),
            })
        if sys.platform != "darwin":
            return jsonify({
                "success": False,
                "error": "Install ExifTool with your Linux package manager, then restart Vireo.",
            })

        brew = find_homebrew()
        if not brew:
            if exiftool_ships_with_vireo():
                return jsonify({
                    "success": False,
                    "error": (
                        "Vireo includes ExifTool, but its copy could not run. "
                        "Reinstall Vireo to restore it."
                    ),
                })
            return jsonify({
                "success": False,
                "error": "Homebrew is not installed. Install it from https://brew.sh, then run: brew install exiftool",
            })

        try:
            result = subprocess.run(
                [brew, "install", "exiftool"],
                capture_output=True, text=True, timeout=300,
                **no_window_kwargs(),
            )
            if result.returncode == 0:
                # A GUI-launched app may not inherit Homebrew's bin directory
                # on PATH. Re-resolve and probe the installed tool before
                # claiming Repair succeeded; ``find_exiftool`` also checks
                # Homebrew's standard off-PATH locations on macOS.
                clear_exiftool_cache()
                installed = exiftool_status()
                if installed["available"]:
                    return jsonify({
                        "success": True,
                        "message": "exiftool installed successfully",
                        "exiftool": installed,
                    })
                return jsonify({
                    "success": False,
                    "error": (
                        "Homebrew finished, but Vireo could not run ExifTool. "
                        "Run 'brew install exiftool' in Terminal, then retry."
                    ),
                    "exiftool": installed,
                })
            else:
                return jsonify({
                    "success": False,
                    "error": f"brew install failed: {result.stderr[:500]}",
                })
        except subprocess.TimeoutExpired:
            return jsonify({"success": False, "error": "Installation timed out after 5 minutes"})
        except Exception as e:  # broad: install and probe failures are shown to the user as the error
            log.warning("ExifTool install via Homebrew failed", exc_info=True)
            return jsonify({"success": False, "error": str(e)})

    @blueprint.route("/api/recent-destinations", methods=["POST"])
    def api_recent_destinations_add() -> ResponseReturnValue:
        """Remember a destination selected in a folder picker."""
        import config as cfg

        body = request.get_json(silent=True) or {}
        destination = body.get("path")
        if not isinstance(destination, str) or not destination:
            return json_error("path is required", status=400)
        if not os.path.isabs(destination):
            return json_error("path must be absolute", status=400)

        # Use a raw read-modify-write so recording this convenience history
        # neither pins DEFAULTS into config.json nor races settings autosaves.
        with settings_write_lock:
            raw = read_raw_config_file()
            ingest = raw.get("ingest")
            ingest = dict(ingest) if isinstance(ingest, dict) else {}
            existing = ingest.get("recent_destinations")
            existing = existing if isinstance(existing, list) else []
            recents = [
                item for item in existing
                if isinstance(item, str) and item and item != destination
            ]
            recents.insert(0, destination)
            recents = recents[:5]
            ingest["recent_destinations"] = recents
            raw["ingest"] = ingest
            cfg.save(raw)

        return jsonify({"ok": True, "recent_destinations": recents})

    @blueprint.route("/api/exiftool/status")
    def api_exiftool_status() -> ResponseReturnValue:
        """Report whether the exiftool binary is installed.

        exiftool is the metadata backbone for every scan (capture date, GPS,
        camera/lens, dimensions). When it's absent scans still complete but
        produce no metadata, so the welcome flow and Settings surface this
        check up-front rather than letting the failure stay silent in the log.
        """
        from metadata import exiftool_status
        return jsonify(exiftool_status())

    @blueprint.route("/api/volumes", methods=["GET"])
    def api_volumes() -> ResponseReturnValue:
        """List mounted volumes (macOS/Windows/Linux) to help find SD cards."""
        import platform
        volumes = []
        seen_paths: set[str] = set()

        def _add_volume(name: str, path: str) -> None:
            if path not in seen_paths and os.path.isdir(path):
                seen_paths.add(path)
                volumes.append({"name": name, "path": path})

        def _scan_dir(vol_dir: str) -> None:
            """List direct children of *vol_dir* as volumes."""
            if os.path.isdir(vol_dir):
                try:
                    entries = sorted(os.listdir(vol_dir))
                except PermissionError:
                    return
                for name in entries:
                    _add_volume(name, os.path.join(vol_dir, name))

        def _scan_windows_drives() -> None:
            """Enumerate mounted drive letters via the Win32 API."""
            import ctypes
            import string

            kernel32 = ctypes.windll.kernel32
            # Suppress the "no disk in drive" hardware error dialog that can
            # otherwise pop up when probing not-ready removable drives.
            # SetErrorMode is process-wide, so the save/probe/restore must
            # be serialized — without the lock, concurrent /api/volumes
            # requests can interleave and leave the process in the wrong
            # mode mid-probe.
            SEM_FAILCRITICALERRORS = 0x0001
            with _WIN_ERROR_MODE_LOCK:
                old_mode = kernel32.SetErrorMode(SEM_FAILCRITICALERRORS)
                try:
                    bitmask = kernel32.GetLogicalDrives()
                    for i, letter in enumerate(string.ascii_uppercase):
                        if not (bitmask >> i) & 1:
                            continue
                        root = f"{letter}:\\"
                        # Skip drives with no media inserted (empty card
                        # readers, optical drives) — only ready drives are
                        # real volumes.
                        if not os.path.isdir(root):
                            continue
                        label = None
                        try:
                            buf = ctypes.create_unicode_buffer(261)
                            if kernel32.GetVolumeInformationW(
                                ctypes.c_wchar_p(root), buf, len(buf),
                                None, None, None, None, 0,
                            ):
                                label = buf.value or None
                        except Exception:
                            # broad: the label is cosmetic; the drive letter still lists.
                            log.debug("Could not read the volume label of %s", root, exc_info=True)
                            label = None
                        name = f"{label} ({letter}:)" if label else f"{letter}:"
                        _add_volume(name, root)
                finally:
                    kernel32.SetErrorMode(old_mode)

        if platform.system() == "Darwin":
            _scan_dir("/Volumes")
        elif platform.system() == "Windows":
            _scan_windows_drives()
        else:
            # /media — flat list of mount points
            _scan_dir("/media")
            # /run/media — systemd convention: /run/media/<user>/<volume>
            run_media = "/run/media"
            if os.path.isdir(run_media):
                try:
                    run_media_entries = sorted(os.listdir(run_media))
                except PermissionError:
                    run_media_entries = []
                for user_dir in run_media_entries:
                    user_path = os.path.join(run_media, user_dir)
                    if os.path.isdir(user_path):
                        try:
                            entries = sorted(os.listdir(user_path))
                        except PermissionError:
                            continue
                        for name in entries:
                            _add_volume(name, os.path.join(user_path, name))
            # /mnt — traditional mount point
            _scan_dir("/mnt")

        return jsonify(volumes)

    @blueprint.route("/api/system/info")
    def api_system_info() -> ResponseReturnValue:
        """Return system information: ONNX Runtime, hardware."""
        info = runtime_execution_info()
        import config as cfg
        from platform_support import platform_support_info

        try:
            effective = get_db().get_effective_config(cfg.load())
        except Exception:  # broad: library overrides are optional here; the global config still answers
            log.warning(
                "Could not apply library overrides for system info; using global config",
                exc_info=True,
            )
            effective = cfg.load()
        info["platform_support"] = platform_support_info(effective)

        # "installed" requires both module AND weights — module-only
        # lets classify silently fall back to full-image classification.
        try:
            from detector import MEGADETECTOR_ONNX_PATH

            if os.path.isfile(MEGADETECTOR_ONNX_PATH):
                size_mb = round(os.path.getsize(MEGADETECTOR_ONNX_PATH) / 1024 / 1024, 1)
                info["megadetector"] = "installed"
                info["megadetector_detail"] = "MegaDetector V6 (YOLOv9-c) — subject detection for crop-based classification"
                info["megadetector_weights"] = "downloaded"
                info["megadetector_weights_path"] = MEGADETECTOR_ONNX_PATH
                info["megadetector_weights_size"] = f"{size_mb} MB"
            else:
                info["megadetector"] = "weights_missing"
                info["megadetector_detail"] = (
                    "MegaDetector V6 ONNX weights not downloaded. To enable subject detection, "
                    "download the model from Settings → Identification → Manage models."
                )
                info["megadetector_weights"] = "not downloaded"
                info["megadetector_weights_path"] = None
                info["megadetector_weights_size"] = None
        except ImportError:
            info["megadetector"] = "unavailable"
            info["megadetector_detail"] = "detector module not available"

        return jsonify(info)

    @blueprint.route("/api/system/mcp-config")
    def api_system_mcp_config() -> ResponseReturnValue:
        """Client setup for this install, retaining the original Claude fields."""
        from mcp_server import connect_info

        return jsonify(connect_info())

    def _claude_desktop_refusal() -> ErrorResponse | None:
        """A refusal for a request from another machine, else ``None``.

        The file is in the user's home folder, so only a request from this
        machine may read or change it, as with remote setup.
        """
        if request.remote_addr not in ("127.0.0.1", "::1"):
            return json_error("Claude Desktop setup is only available from this computer", 403)
        return None

    def _claude_desktop() -> tuple[ClaudeDesktopConfig, JsonDict]:
        """Claude Desktop's settings file and this installation's entry for it."""
        from mcp_server import SERVER_NAME, connect_info

        entry = connect_info()["claude_desktop"]["mcpServers"][SERVER_NAME]
        return ClaudeDesktopConfig.for_this_computer(sys.platform, SERVER_NAME), entry

    @blueprint.get("/api/system/claude-desktop")
    def api_claude_desktop_status() -> ResponseReturnValue:
        """Whether Claude Desktop's settings file starts this Vireo installation."""
        refusal = _claude_desktop_refusal()
        if refusal is not None:
            return refusal
        desktop, entry = _claude_desktop()
        return jsonify(desktop.status(entry))

    @blueprint.route("/api/system/claude-desktop", methods=["POST", "DELETE"])
    def api_claude_desktop_change() -> ResponseReturnValue:
        """Add (POST) or remove (DELETE) Vireo in Claude Desktop's settings file."""
        refusal = _claude_desktop_refusal()
        if refusal is not None:
            return refusal
        desktop, entry = _claude_desktop()
        try:
            result = desktop.add(entry) if request.method == "POST" else desktop.remove(entry)
        except ClaudeDesktopConfigError as exc:
            log.warning("Claude Desktop settings change refused: %s", exc.message)
            return jsonify({**desktop.status(entry), "message": exc.message, "changed": False}), 409
        return jsonify(result)

    @blueprint.post("/api/system/mcp-check")
    def api_system_mcp_check() -> ResponseReturnValue:
        """Probe stdio and read the discovered catalog, never client status."""
        from mcp_diagnostics import check_connection

        return jsonify(check_connection())

    @blueprint.route("/api/scan/status")
    def api_scan_status() -> ResponseReturnValue:
        db = get_db()

        # DB file size
        db_size = 0
        if os.path.exists(db_path):
            db_size = os.path.getsize(db_path)

        # Thumbnail cache size
        thumb_dir = config["THUMB_CACHE_DIR"]
        thumb_size = 0
        if os.path.isdir(thumb_dir):
            for f in os.listdir(thumb_dir):
                fp = os.path.join(thumb_dir, f)
                if os.path.isfile(fp):
                    thumb_size += os.path.getsize(fp)

        # ``photo_count`` is the library's total inventory (includes photos
        # in folders flagged 'missing'), so the dashboard's headline number
        # stays honest when an external drive is unmounted instead of
        # collapsing to 0. ``accessible_photo_count`` is the actionable
        # subset; when it's lower, the dashboard surfaces the gap.
        # ``keyword_count`` likewise reports inventory-wide so the Keywords
        # card agrees with the Top Species / Other Keywords charts (which
        # also count photos in missing folders).
        return jsonify(
            {
                "photo_count": db.photos.count_in_workspace(),
                "accessible_photo_count": db.photos.count(),
                "missing_folder_count": len(db.folders.missing()),
                "folder_count": db.folders.count(),
                "keyword_count": db.keywords.count_in_workspace(),
                "pending_changes": db.pending_changes.count(),
                "db_size": db_size,
                "thumb_cache_size": thumb_size,
            }
        )

    @blueprint.route("/api/logs/stream")
    def api_log_stream() -> ResponseReturnValue:
        """SSE stream of all server log output.

        Auto-closes after 6s of inactivity to prevent stale connections
        from exhausting Flask's thread pool during page navigation.
        The browser's EventSource will auto-reconnect.
        """
        broadcaster = get_log_broadcaster()
        q = broadcaster.subscribe()

        def generate() -> Iterator[str]:
            idle_count = 0
            try:
                while True:
                    try:
                        record = q.get(timeout=2)
                        yield f"event: log\ndata: {json.dumps(record)}\n\n"
                        idle_count = 0
                    except queue.Empty:
                        idle_count += 1
                        yield ": keepalive\n\n"
                        # Close after ~6s idle to free the thread
                        if idle_count >= 3:
                            return
            except GeneratorExit:
                pass
            finally:
                broadcaster.unsubscribe(q)

        return Response(
            generate(),
            mimetype="text/event-stream",
            headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
        )

    @blueprint.route("/api/logs/recent")
    def api_logs_recent() -> ResponseReturnValue:
        count = min(max(1, request.args.get("count", 100, type=int)), 1000)
        if request.args.get("include_issues") == "1":
            return jsonify(get_log_broadcaster().recent_with_issues(count))
        minimum = {"ERROR": logging.ERROR, "WARNING": logging.WARNING}.get(request.args.get("minimum", ""))
        return jsonify(get_log_broadcaster().get_recent(count, minimum=minimum))

    def collect_report(description: str) -> JsonDict:
        import platform

        vireo_version = _application_version()

        # --- App state ---
        db, ws_name, folder_count, photo_count, pred_count = (
            _issue_report_app_state(get_db)
        )

        # --- Recent jobs ---
        try:
            recent_jobs = get_runner().get_history(db, limit=10)
        except Exception:  # broad: the issue report collects what it can
            log.warning("Could not read job history for issue report", exc_info=True)
            recent_jobs = []

        # --- Config (sanitized) ---
        import config as cfg

        sanitized_config = _redact_issue_report_config(cfg.load())

        private_paths, _sanitize_private_values = _issue_report_private_values(db)

        sanitized_logs = _sanitize_private_values(
            get_log_broadcaster().get_recent(200)
        )

        filesystems, support_info, execution_info = (
            _issue_report_platform(private_paths)
        )

        # --- Build the bundle ---
        from datetime import datetime

        return {
            "description": description,
            "timestamp": datetime.now(UTC).isoformat(),
            "vireo_version": vireo_version,
            "system": {
                "platform": platform.platform(),
                "python": sys.version,
                "architecture": platform.machine(),
                "inference_device": execution_info.get("device"),
                "inference_providers": execution_info.get("onnxruntime_providers", []),
                "platform_support": support_info,
                "library_filesystems": filesystems,
            },
            "logs": sanitized_logs,
            "desktop_logs": _sanitize_private_values(_recent_desktop_logs()),
            "app_state": {
                "workspace": ws_name,
                "folders": folder_count,
                "photos": photo_count,
                "predictions": pred_count,
            },
            "recent_jobs": _sanitize_private_values(_redact(recent_jobs)),
            "config": sanitized_config,
        }

    @blueprint.route("/api/report-issue", methods=["POST"])
    def api_report_issue() -> ResponseReturnValue:
        """Prepare a public draft or a separate local download without contacting GitHub."""
        import platform

        data = request.get_json(force=True, silent=True)
        if not isinstance(data, dict):
            return json_error("A description is required")
        action = data.get("action")
        description = data.get("description", "")
        if not isinstance(description, str) or (action != "download" and not description.strip()):
            return json_error("A description is required")
        description = description.strip()

        if action == "draft":
            # Build the public text independently so new diagnostic fields stay local.
            include_system = data.get("include_system", False)
            if not isinstance(include_system, bool):
                return json_error("include_system must be true or false")
            if include_system:
                system = platform.system()
                release = platform.release()
                if system == "Darwin":
                    system, release = "macOS", platform.mac_ver()[0]
                description += (
                    f"\n\nVireo {_application_version()} on {system} {release} ({platform.machine()})"
                )
            return jsonify({"body": description})
        if action not in (None, "download"):
            return json_error("Unknown report action")

        diagnostics = data.get("include_diagnostics", True)
        if not isinstance(diagnostics, bool):
            return json_error("include_diagnostics must be true or false")
        bundle = collect_report(description) if diagnostics else {"description": description}
        return jsonify({"status": "download", "diagnostics": bundle})

    return blueprint
