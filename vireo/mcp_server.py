"""Vireo's MCP server: the catalog as tools for Claude Code, Claude Desktop
and any other Model Context Protocol client.

The server speaks MCP over stdio (the client spawns it) and reaches the
running Vireo over its HTTP API with the per-runtime token, exactly like a
script following ``docs/headless-api.md``. It opens no database and spawns no
instance: when nothing is running, every tool answers with the same plain
error telling the user to open Vireo.

Entry points: ``vireo-server --mcp`` from the packaged app and
``python vireo/app.py --mcp`` from a checkout (``app.main`` dispatches here
before the single-instance guard, since this process is not an instance).
``connect_info()`` builds the client-side configuration for this install;
``/api/system/mcp-config`` serves it to the Settings page.

Design: ``docs/plans/2026-10-17-mcp-server-design.md``.
"""

import contextlib
import hashlib
import ipaddress
import json
import os
import secrets
import shlex
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

from mcp import types as mcp_types
from mcp.server.mcpserver import Image, MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from runtime import read_runtime_json

SERVER_NAME = "vireo"

NOT_RUNNING_MESSAGE = (
    "Vireo is not running. Open Vireo and try again. On a computer without a "
    "screen, start it with --headless."
)
BAD_TOKEN_MESSAGE = (
    "Vireo refused the connection's credentials. Restart Vireo and try again. "
    "If you set VIREO_TOKEN yourself, make sure it matches the token in "
    "runtime.json in Vireo's data folder."
)
TIMEOUT_MESSAGE = (
    "Vireo is running but did not answer in {seconds:g} seconds. It may still be "
    "working on the request, so check the result in Vireo before repeating a change."
)
UNPAIRED_URL_MESSAGE = (
    "VIREO_URL and VIREO_TOKEN overrides must be supplied together; "
    "runtime credentials are never borrowed by an override."
)
NON_LOOPBACK_URL_MESSAGE = (
    "VIREO_URL must be a numeric loopback HTTP origin "
    "(http://127.0.0.1:... or http://[::1]:...). "
    "Names, remote targets, credentials and URL paths are not supported."
)
_LOOPBACK_HOSTS = frozenset({"127.0.0.1", "::1"})

INSTRUCTIONS = """\
Vireo is the user's wildlife photo catalog. Use list_photo_views and
browse_photo_view to read the library or a saved view. The user's temporary
Browse filters belong to their window. list_library_folders shows discovery
settings. Search, editing and processing share the same catalog. Photo IDs
are stable. Folder, collection and keyword IDs come from the list and search tools.

For a multi-step task, first call get_workflow_guide with the relevant name:
vireo-import (import and review), vireo-adjudicate-bursts (cull), vireo-export
(curate and export), vireo-species-views (identification set), or
vireo-audit-subjects (check subject evidence). Follow the photographer's scope
and preferences. For a troubleshooting case, get_error_context includes the guide.

Judging photos: never judge focus or sharpness from a thumbnail or a preview.
Use view_photo(view="preview") for composition and pose,
view_photo(view="subject") to identify the animal, and focus_crop, which shows
unresized pixels, to judge focus. quality_analyzed is true only when Vireo's subject
analysis is complete for the photo's current inputs and settings (the same
readiness check Vireo's own burst ranking uses); analysis_status is not_run,
incomplete, failed, complete or unknown (readiness could not be checked), with
analysis_reasons saying why. Quality fields (quality_score, sharpness,
subject_sharpness) can appear before analysis is complete, for example while
a Process run is between detection and segmentation; then quality_preliminary
is true and the numbers are not comparison evidence. A photo's quality_score
measures its own subject region; a burst frame's quality is a composite ranked
within that burst. They are different measures, so do not compare one with the
other, and a photo can have either without the other. The reasons
segmentation_no_subject and empty_subject_mask mean segmentation found no
subject in the detected region. The photo has no subject measurements and is
excluded from ranking. Process reuses segmentation_no_subject for unchanged
inputs. Retry runs segmentation again. get_photo adds
analysis_explanation.

Several photos at once: contact_sheet draws up to 12 photos in one labeled
image. Use view="source" to compare unedited frames across encounters and
neighboring poses. Weigh visible eyes and head angle alongside action,
behavior and composition. Check cell status and judge focus with focus_crop.

Bursts: list_bursts lists a folder's bursts and burst ranks one burst's frames.
The ranking is provisional: Vireo names no keeper, so compare the frames with
focus_crop before flagging any. A burst with the reason unanalyzed_frames has
frames the ranking does not cover; run Process on them before choosing.

Process: detection, species, masks and quality come from a Process run, which
can take hours. preview_process says what a run would do and replace, and
returns a token; tell the user, and call start_process only when they asked for
the run. Its counts are estimates: report what get_job says happened.

Edits: suggest_crop, suggest_tone and view_edit change nothing. Check the full
animal against the source even when review_reasons is empty. Compare the proposed
edit with the original and a strong alternative using view_edit(compare_with=...).
Highlights are candidates. save_edit is one Undo step and refuses to replace
an edit the photo already has. That edit is the user's: export it as it is, or
put another look in save_edit_copy, which leaves it alone.

Exports: Undo cannot remove exported files. preview_export reports what would
be written and returns a token; show the user the destination, and call
start_export with that token. Preserve the preset's location choice unless
the user requests an override. Without a preset, GPS is off by default. Check
metadata.requested_fields and tell the user whether GPS will be included.
Follow the job with get_job and report what it
wrote, not what was asked for.

Writing: set_flag, set_rating, add_keyword and remove_keyword change the
catalog through the same routes the UI uses, so each call is one Undo step
in Vireo. Do not flag photos the user already flagged unless asked.

Species: get_species_evidence returns per-subject predictions, score meanings,
uncertainty, species-list provenance and inspection candidates for exact IDs.
Each prediction's evidence.geography says whether iNaturalist has research-grade
observations of that species within 50 km of the photo's location (rounded to a
half-degree grid), from lists a Process run stored. not_recorded_nearby is
context, never an exclusion, and unknown gives its reason; quote the explanation.
A pending prediction that is not_recorded_nearby carries a review reason saying
so, which is a prompt to look and not a rejection. Its geography.nearby_relatives
lists the species of the same genus that are on the list: a fact about the list,
never an identification to assign without looking. evidence.model_candidates
gives each model's species its own geography, and evidence.location_comparison
has a sentence when the list holds one model's species and not another's. That
sentence alone picks no candidate. evidence.location_pick is present on the two
predictions of a region where the user's settings let the list decide which
model's species Highlights shows: role says whether this prediction is the one
shown (chosen) or the higher-scored one it replaced (displaced). It is a choice
between two models' guesses, not an identification, and it accepts nothing;
quote its explanation whenever you name that species. A decision of
best_of_each_species carries location_pick when its photo is under the species
for that reason.
It does not verify same-animal continuity or approve label propagation. Inspect
the frame and the specified detection using view_photo(view="subject",
detection_id=...). Use preview_species_assignment, then apply_species_assignment
with the unchanged selection, provenance and returned token. Preserve existing
identifications; model confidence is not a probability of correct identification.

For website representatives, use start_representative_review for a single
confirmed species and get_representative_review for Vireo's comparisons.
Use record_representative_preference only for a choice the photographer
explicitly made. Never submit your own ranking as the photographer's feedback.

Best photos: best_of_each_species lists one photo per species for a folder, a
collection, a date range or the whole library. Each species has a decision
saying why its first photo leads: highlight (it is a highlight of the species
and no other highlight there beats it), tie (several highlights nobody has
compared, listed in tied_photo_ids; the newest is shown meanwhile), pick (a
flagged pick, by Vireo's score), score or unanalyzed (nothing is highlighted
there; Vireo ordered it). A species has one list of highlights, shown as
Highlight 1, 2, ... on the Highlights page; the number is a photo's place
among the highlights in the set being shown. To settle a tie or replace a
guess, list more of that species (species=..., per_species=N, with
distinct_bursts=true so the N are different moments), compare the
candidates with view_photo(view="subject") and view_photo(view="preview"),
then call choose_best_photo with the photos it beat in over and a reason. That
makes the photo a highlight ahead of them. A highlight leads the species in
the whole library, so Vireo refuses a choice that was not compared with the
library's strongest photos from other days, and names them. To mark a trip's
best frames without that comparison, use set_flag. Leave a
decision whose source is the user's alone unless asked to revisit it.
When no highlight leads and no photo here has the species as its subject,
the decision is in_frame or outside_crop. Each photo's species_presence names
its role for this species; subject_species names the photo's subject. A pick
and score describe that subject, not another species merely in the frame.
"""

_QUALITY_METRIC_KEYS = ("quality_score", "sharpness", "subject_sharpness", "subject_size")
_PHOTO_SUMMARY_KEYS = (
    "id", "filename", "folder_id", "timestamp", "rating", "flag", "color_label",
    "width", "height", "camera_make", "camera_model", "iso",
    *_QUALITY_METRIC_KEYS,
    "latitude", "longitude", "location_status", "species",
)
_PHOTO_DETAIL_KEYS = _PHOTO_SUMMARY_KEYS + (
    "path", "folder_name", "companion_path", "working_copy_path",
    "xmp_path", "xmp_exists", "location", "file_size", "wildlife_excluded",
)
# EXIF tags worth surfacing without the whole dump. ExifTool groups them
# (``EXIF``, ``Composite``, ``MakerNotes``...); the first group holding a tag
# wins.
_EXPOSURE_TAGS = ("ExposureTime", "ShutterSpeed", "FNumber", "Aperture",
                  "FocalLength", "LensModel", "LensID", "ExposureCompensation")
_BURST_QUALITY_KEYS = (
    "quality_pct", "quality", "focus", "focus_basis", "sharpness", "subject_detail", "exposure",
    "crop_complete",
)
_BURST_CARD_KEYS = (
    "id", "filename", "rank", "role", "label", *_BURST_QUALITY_KEYS,
    "flag", "rating", "reasons", "reject_reasons", "detection_count", "has_mask",
    "selection_eligible", "analysis_status", "analysis_reasons",
    "automatic_keep_eligible", "keep_status", "keep_reasons",
)
_BURST_KEYS = (
    "seed_photo_id", "scope_method", "count", "burst_photo_count", "coverage", "scored", "unscored_reason",
    "best_photo_id", "best_filename", "best_reasons", "suggested_reject_ids", "alternate_ids",
    "ranked_candidate_id", "ranking_status", "keep_review_message",
)
# The review reasons a burst can carry (``burst_evidence.AMBIGUITY_CODES``; a
# test keeps them equal). The server process never imports the scorer.
BURST_REASONS = (
    "positive_keep_not_validated", "unanalyzed_frames", "close_call", "no_eye_located",
    "subject_touches_edge", "multiple_subjects", "all_rejected", "subject_identity_uncertain",
    "subject_identity_conflict", "multiple_matching_subjects", "subject_analysis_missing",
    "invalid_subject_mask", "subject_region_differs_from_neighbors",
)
DEFAULT_BURST_PAGE = 50
MAX_BURST_PAGE = 200
# Match the route's default seed window. Pass a longer chain's frame count to rank it all.
DEFAULT_RANKED_FRAMES = 120
DEFAULT_FRAME_PAGE = 50
# Side of a focus crop in unresized pixels, within the route's 128-1024.
DEFAULT_FOCUS_SIZE = 768
# Below this share of the original's size a decoded image is a downsized copy
# (``focus_crop.prefer_original`` draws the same line).
FULL_SCALE = 0.98
# The names a recipe may use (``edit_recipe``; tests keep them equal). The app
# ignores a name it does not know, so a misspelled one would save nothing.
RECIPE_KEYS = ("version", "crop", "rotation", "straighten", "flip", "adjustments", "local", "disabled")
ADJUSTMENT_KEYS = (
    "exposure", "highlights", "shadows", "whites", "blacks", "contrast", "vibrance", "saturation",
    "texture", "clarity", "dehaze", "sharpen", "sharpen_radius", "noise_reduction", "denoise_mode",
    "distortion", "vignetting", "defringe_purple", "defringe_green", "lens_profile",
    "white_balance", "temperature", "tint", "tone_curve", "point_curves", "point_color", "hsl",
    "color_grading",
)
# Names inside the objects the app reads without refusing unknown ones; it
# refuses them itself in the other nested adjustments and local adjustments.
NESTED_RECIPE_KEYS = {
    "crop": ("x", "y", "w", "h"),
    "flip": ("horizontal", "vertical"),
    "adjustments.white_balance": ("temperature", "tint"),
    "local": ("mask", "regions", "background_denoise", "ranges"),
    "local.mask": ("ref", "source_digest", "corrected", "feather"),
    "local.regions": ("region", "adjustments"),
    "local.ranges": ("name", "region", "mode", "low", "high", "softness", "hue", "width", "adjustments", "brush"),
}
DEFAULT_EDIT_SIZE = 1600
MIN_EDIT_SIZE, MAX_EDIT_SIZE = 256, 2048
OUTDATED_APP_MESSAGE = (
    "The running Vireo is older than this connector and cannot {what}. Update Vireo and try again."
)
# Previews of one kind a start tool can still redeem; older ones must be previewed again.
MAX_PENDING_PREVIEWS = 20
MAX_JOB_WAIT = 50
JOB_POLL_SECONDS = 1.0
TERMINAL_JOB_STATUSES = ("completed", "failed", "cancelled")
_JOB_KEYS = ("id", "type", "status", "started_at", "finished_at", "current_step", "historical")
_STEP_KEYS = ("id", "label", "status", "progress", "summary", "error", "error_count", "photo_issues")
_PROGRESS_KEYS = ("current", "total", "current_file", "phase")
# Longest list a job result keeps before it is cut and its length reported.
MAX_JOB_LIST = 50
FIND_HEAD = 'Find the head with view_photo(view="source") and pass its center_x and center_y.'
_COLLECTION_KEYS = ("id", "name", "photo_count", "available_photo_count",
                    "offline_photo_count", "has_visual", "can_add_photos")
_FOLDER_KEYS = ("id", "name", "parent_id", "path", "photo_count", "status",
                "is_library_root", "is_workspace_root")

PREVIEW_SIZE = 1920
# Most photos one contact sheet holds (``services.contact_sheet.MAX_SHEET_PHOTOS``;
# a test keeps them equal).
MAX_SHEET_PHOTOS = 12
CONTACT_SHEET_HEADER = "X-Vireo-Contact-Sheet"
DEFAULT_PAGE_SIZE = 25
MAX_PAGE_SIZE = 200
# One ``/api/photos/analysis-readiness`` call takes at most this many ids
# (``services.analysis_retry.MAX_READINESS_IDS``; a test keeps them equal).
MAX_READINESS_IDS = 200
READINESS_PATH = "/api/photos/analysis-readiness"
READINESS_UNCHECKED = "Analysis readiness was not checked."


class VireoError(ToolError):
    """A tool failure whose message is meant for the person reading the chat.

    A ``ToolError`` reaches the client verbatim; any other exception is
    reported as a bare "Error executing tool".
    """


def _loopback_base_url(value):
    """Canonical numeric-loopback origin only; never trust parser normalization."""
    if not isinstance(value, str) or not value or any(c.isspace() or ord(c) < 32 or ord(c) == 127 for c in value):
        raise VireoError(NON_LOOPBACK_URL_MESSAGE)
    try:
        parts = urllib.parse.urlsplit(value)
        address = ipaddress.ip_address(parts.hostname or "")
        port = parts.port
    except ValueError as exc:
        raise VireoError(NON_LOOPBACK_URL_MESSAGE) from exc
    if (
        parts.scheme != "http" or address.compressed not in _LOOPBACK_HOSTS
        or parts.username is not None or parts.password is not None
        or parts.path not in {"", "/"} or "?" in value or "#" in value
        or "%" in (parts.hostname or "") or parts.netloc.endswith(":")
        or (port is not None and not 1 <= port <= 65535)
    ):
        raise VireoError(NON_LOOPBACK_URL_MESSAGE)
    host = f"[{address.compressed}]" if address.version == 6 else address.compressed
    return f"{parts.scheme}://{host}" + (f":{port}" if port is not None else "")


def _is_loopback_http(url):
    """Whether the exact origin satisfies the capability destination boundary."""
    try:
        _loopback_base_url(url)
        return True
    except VireoError:
        return False


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        """Never forward the runtime capability to another origin or port."""
        return None


class VireoClient:
    """HTTP access to the running Vireo.

    ``base_url`` / ``token`` default to ``VIREO_URL`` / ``VIREO_TOKEN`` and
    then to ``~/.vireo/runtime.json``, read on every request so an instance
    started after the MCP client connected is found without a restart.
    """

    def __init__(self, base_url=None, token=None, timeout=120.0):
        self._base_url = base_url
        self._token = token
        self.timeout = timeout

    def _resolve(self):
        base_url = self._base_url if self._base_url is not None else os.environ.get("VIREO_URL")
        token = self._token if self._token is not None else os.environ.get("VIREO_TOKEN")
        if base_url is not None or token is not None:
            if not isinstance(base_url, str) or not base_url or not isinstance(token, str) or not token:
                raise VireoError(UNPAIRED_URL_MESSAGE)
            return _loopback_base_url(base_url), token
        runtime = read_runtime_json()
        if not runtime:
            raise VireoError(NOT_RUNNING_MESSAGE)
        port = runtime.get("port")
        if isinstance(port, bool) or not isinstance(port, int) or not 1 <= port <= 65535:
            raise VireoError(NOT_RUNNING_MESSAGE)
        token = runtime.get("token")
        if not isinstance(token, str) or not token:
            raise VireoError(BAD_TOKEN_MESSAGE)
        return f"http://127.0.0.1:{port}", token

    def request(self, method, path, params=None, json_body=None):
        """Return ``(status, headers, body_bytes)`` for one request."""
        base_url, token = self._resolve()
        url = base_url + path
        if params:
            query = {k: v for k, v in params.items() if v is not None}
            if query:
                url += "?" + urllib.parse.urlencode(query)
        data = None
        headers = {"X-Vireo-Token": token, "Accept": "application/json, image/jpeg"}
        if json_body is not None:
            data = json.dumps(json_body).encode("utf-8")
            headers["Content-Type"] = "application/json"
        req = urllib.request.Request(url, data=data, method=method, headers=headers)
        try:
            opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), _NoRedirect())
            with opener.open(req, timeout=self.timeout) as resp:
                return resp.status, resp.headers, resp.read()
        except urllib.error.HTTPError as err:
            return err.code, err.headers, err.read()
        except TimeoutError as err:
            raise VireoError(TIMEOUT_MESSAGE.format(seconds=self.timeout)) from err
        except (urllib.error.URLError, ConnectionError, OSError) as err:
            raise VireoError(NOT_RUNNING_MESSAGE) from err

    # -- helpers over ``request`` ------------------------------------------

    def _check(self, status, headers, body):
        if 200 <= status < 300:
            return
        if status == 401:
            raise VireoError(BAD_TOKEN_MESSAGE)
        message = ""
        if "json" in (headers.get("Content-Type") or ""):
            try:
                message = json.loads(body.decode("utf-8")).get("error") or ""
            except (ValueError, AttributeError):
                message = ""
        if not message:
            message = body.decode("utf-8", "replace").strip()[:300]
        raise VireoError(f"Vireo answered {status}: {message or 'no detail'}")

    def get_json(self, path, params=None):
        status, headers, body = self.request("GET", path, params=params)
        self._check(status, headers, body)
        return json.loads(body.decode("utf-8"))

    def _send_json(self, method, path, json_body):
        status, headers, body = self.request(method, path, json_body=json_body or {})
        self._check(status, headers, body)
        return json.loads(body.decode("utf-8")) if body else {}

    def post_json(self, path, json_body=None):
        return self._send_json("POST", path, json_body)

    def put_json(self, path, json_body=None):
        return self._send_json("PUT", path, json_body)

    def get_with_headers(self, path, params=None):
        """``(headers, body)``, for a route that describes its image in headers."""
        status, headers, body = self.request("GET", path, params=params)
        self._check(status, headers, body)
        return headers, body

    def get_bytes(self, path, params=None):
        headers, body = self.get_with_headers(path, params)
        return headers.get("Content-Type", ""), body


# -- payload trimming ---------------------------------------------------------

def _pick(row, keys):
    return {key: row[key] for key in keys if key in row}


def _burst_frame(card):
    """A ``burst`` frame with its quality fields nulled when ineligible.

    The best-batch cleanup nulls ``SCORE_FIELDS`` but leaves raw measurements
    like ``subject_tenengrad`` (surfaced here as ``sharpness``) in place. The
    tool guidance says ineligible frames carry no comparison numbers, so null
    every surfaced quality metric together.
    """
    frame = _pick(card, _BURST_CARD_KEYS)
    if frame.get("selection_eligible") is False:
        for key in _BURST_QUALITY_KEYS:
            if key in frame:
                frame[key] = None
    return frame


def _burst_entry(burst):
    """One ``list_bursts`` row: enough to choose a burst, not to judge it."""
    names = burst.get("filenames") or [None, None]
    return {
        **_pick(burst, ("seed_photo_id", "ranked_candidate_id", "scored", "flags")),
        "first_filename": names[0],
        "last_filename": names[-1],
        # This listing ranked ``ranked_frames`` of them; ``burst`` can rank more.
        "frames": burst.get("burst_photo_count"),
        "ranked_frames": burst.get("count"),
        "analyzed_frames": (burst.get("coverage") or {}).get("with_quality"),
        "reasons": _burst_reasons(burst),
    }


def _burst_reasons(burst):
    rows = (burst.get("ambiguity") or {}).get("reasons") or []
    return list(dict.fromkeys(row["code"] for row in rows))


def _burst_unflagged(burst):
    flags = burst.get("flags") or {}
    return not flags.get("flagged") and not flags.get("rejected")


def _header_floats(headers, name):
    """A header's comma-separated numbers, or None when it holds none."""
    try:
        return [float(part) for part in headers[name].split(",")]
    except (KeyError, AttributeError, ValueError):
        return None


def focus_crop_facts(headers):
    """What a focus crop shows, read from its ``X-Vireo-Focus-*`` headers.

    ``notes`` says in words what would make the crop misleading: a window
    that misses the head, or pixels that are not the original's.
    """
    def value(name):
        return headers.get(f"X-Vireo-Focus-{name}")

    scale = _header_floats(headers, "X-Vireo-Focus-Original-Scale")
    facts = {
        "basis": value("Basis"),
        "center": _header_floats(headers, "X-Vireo-Focus-Center"),
        "window": _header_floats(headers, "X-Vireo-Focus-Window"),
        "image_size": _header_floats(headers, "X-Vireo-Focus-Raster-Size"),
        "source": value("Source"),
        "original_scale": scale[0] if scale else None,
        "subject_clipped": {"1": True, "0": False}.get(value("Subject-Clipped")),
        "mask_shaded": value("Mask") == "1",
        "detection_id": int(value("Detection-Id")) if value("Detection-Id") else None,
        "eye_status": value("Eye-Status"),
    }
    eye_detail = _header_floats(headers, "X-Vireo-Focus-Eye-Detail")
    if eye_detail:
        facts["eye_tenengrad"] = eye_detail[0]
        facts["eye_measurement_box_xywh"] = _header_floats(headers, "X-Vireo-Focus-Eye-Box")
    facts["notes"] = _focus_notes(facts)
    return facts


def _focus_notes(facts):
    notes = []
    if facts["basis"] == "subject":
        notes.append("Centered on the middle of the subject box, which on a perched bird is "
                     f"usually the body. {FIND_HEAD}")
    elif facts["basis"] == "photo_eye":
        notes.append("Centered on the eye Process located for this photo's subject. That location "
                     "is not tied to this subject analysis and no eye sharpness is reported for "
                     "it; check that the head is in the crop before judging focus.")
    elif facts["basis"] == "autofocus":
        notes.append("Centered on the camera focus point. Check the full frame for the animal before judging focus. "
                     "Use size=1024 for more context or give a manual center.")
    elif facts["basis"] == "frame":
        notes.append(f"No subject box was used; this is the middle of the frame. {FIND_HEAD}")
    if facts["subject_clipped"]:
        notes.append("The crop cuts off part of the animal and may not show its head.")
    scale = facts["original_scale"]
    if scale is None:
        notes.append("How these pixels compare in size with the original's is unknown.")
    elif scale < FULL_SCALE:
        fix = (' Pass source="original" before judging focus.' if facts["source"] == "working_copy"
               else " Full-resolution pixels of the original are not available.")
        notes.append(f"This image was decoded at {scale:.2f} of the original's size.{fix}")
    return notes


def analysis_fields(photo, readiness):
    """What the quality numbers on ``photo`` are worth, from the app's readiness.

    ``readiness`` is one row of ``/api/photos/analysis-readiness`` (``status``,
    ``eligible``, ``reasons``, ``explanation``), ``{"error": text}`` when the
    call failed, or ``None`` when it was never made. ``quality_analyzed`` is
    the app's own verdict that subject analysis is complete for the current
    inputs and settings; it is never inferred from a stored score, which a
    Process run writes before segmentation and quality measurement finish.
    """
    has_scores = any(photo.get(key) is not None for key in _QUALITY_METRIC_KEYS)
    if isinstance(readiness, dict) and "status" in readiness:
        out = {
            "quality_analyzed": bool(readiness.get("eligible")),
            "analysis_status": readiness.get("status"),
            "analysis_reasons": list(readiness.get("reasons") or []),
            "analysis_explanation": readiness.get("explanation"),
        }
    else:
        error = readiness.get("error") if isinstance(readiness, dict) else None
        out = {
            "quality_analyzed": False,
            "analysis_status": "unknown",
            "analysis_reasons": ["readiness_unavailable"],
            "analysis_explanation": error or READINESS_UNCHECKED,
        }
    out["quality_preliminary"] = has_scores and not out["quality_analyzed"]
    return out


def fetch_readiness(client, photo_ids):
    """Readiness rows by photo id, batched; a failed batch records its error.

    A photo the app did not report (no longer visible, say) gets an error row
    too, so no caller can mistake silence for completed analysis.
    """
    ids = list(dict.fromkeys(pid for pid in photo_ids if isinstance(pid, int)))
    rows = {}
    for start in range(0, len(ids), MAX_READINESS_IDS):
        chunk = ids[start:start + MAX_READINESS_IDS]
        try:
            data = client.post_json(READINESS_PATH, {"photo_ids": chunk})
        except VireoError as err:
            rows.update({pid: {"error": str(err)} for pid in chunk})
            continue
        for row in data.get("photos") or []:
            if isinstance(row, dict) and row.get("photo_id") in chunk:
                rows[row["photo_id"]] = row
        for pid in chunk:
            rows.setdefault(pid, {"error": "Vireo reported no analysis readiness for this photo."})
    return rows


def photo_summary(photo, readiness=None):
    """The fields a reader needs to recognise and judge a photo.

    ``readiness`` is this photo's row from ``fetch_readiness``; without one
    the summary says the analysis state is unknown rather than guessing.
    """
    out = _pick(photo, _PHOTO_SUMMARY_KEYS)
    analysis = analysis_fields(photo, readiness)
    if analysis["analysis_status"] != "unknown":
        # The sentence is get_photo's; a list row keeps the codes, except
        # when the state is unknown and the reader needs to know why.
        del analysis["analysis_explanation"]
    out.update(analysis)
    detections = photo.get("detections")
    if isinstance(detections, list):
        out["subjects_detected"] = len(detections)
    if "edit_recipe" in photo:
        out["has_edits"] = bool(photo.get("edit_recipe"))
    return out


def _exposure_from_metadata(metadata):
    if not isinstance(metadata, dict):
        return {}
    found = {}
    for group in metadata.values():
        if not isinstance(group, dict):
            continue
        for tag in _EXPOSURE_TAGS:
            if tag in group and tag not in found:
                found[tag] = group[tag]
    return found


def summarize_photos(client, photos):
    """Summaries for one page of rows, with one readiness call for the page."""
    photos = [p for p in photos if isinstance(p, dict)]
    readiness = fetch_readiness(client, [p.get("id") for p in photos])
    return [photo_summary(p, readiness.get(p.get("id"))) for p in photos]


def photo_detail(photo, include_exif=False, readiness=None):
    out = photo_summary(photo, readiness)
    out["analysis_explanation"] = analysis_fields(photo, readiness)["analysis_explanation"]
    out.update(_pick(photo, _PHOTO_DETAIL_KEYS))
    if "flag_note" in photo:
        note = photo["flag_note"]
        out["flag_note"] = (
            _pick(note, ("flag", "source", "reason", "description", "at"))
            if isinstance(note, dict) else None
        )
    out.update(_pick(photo, ("species_assignments", "assignment_reviews")))
    if "review_workspace_id" in photo:
        out["review_catalog_id"] = photo["review_workspace_id"]
    out["keywords"] = [
        _pick(k, ("id", "name", "type", "display_name", "synonyms", "taxon_id",
                  "source_taxon_id", "scientific_name")) for k in photo.get("keywords") or []
    ]
    detections = photo.get("detections")
    if isinstance(detections, list):
        out["detections"] = [
            _pick(d, ("id", "category", "confidence", "detector_model"))
            for d in detections
        ]
    metadata = photo.get("metadata")
    out["exposure"] = _exposure_from_metadata(metadata)
    if include_exif:
        out["exif"] = metadata
    return out


def check_recipe(recipe):
    """Refuse a recipe holding a name the app would silently ignore."""
    adjustments = recipe.get("adjustments") or {}
    if not isinstance(adjustments, dict):
        raise VireoError("adjustments must be an object")
    unknown = [key for key in recipe if key not in RECIPE_KEYS]
    unknown += [f"adjustments.{key}" for key in adjustments if key not in ADJUSTMENT_KEYS]
    for path, names in NESTED_RECIPE_KEYS.items():
        value = recipe
        for part in path.split("."):
            value = value.get(part) if isinstance(value, dict) else None
        for entry in value if isinstance(value, list) else [value]:
            if isinstance(entry, dict):
                unknown += [f"{path}.{key}" for key in entry if key not in names]
    if unknown:
        raise VireoError(
            f"Vireo has no recipe setting named {unknown}. A recipe holds {list(RECIPE_KEYS)}; "
            f"adjustments holds {list(ADJUSTMENT_KEYS)}; "
            + "; ".join(f"{path} holds {list(names)}" for path, names in NESTED_RECIPE_KEYS.items()) + "."
        )


def job_summary(job):
    """A job without its worker detail; long result lists are cut and counted."""
    progress = job.get("progress")
    errors = job.get("errors")
    errors = errors if isinstance(errors, list) else []
    steps = job.get("steps")
    return {
        **_pick(job, _JOB_KEYS),
        "steps": [_cut_lists(_pick(step, _STEP_KEYS)) for step in steps] if isinstance(steps, list) else [],
        "progress": _pick(progress, _PROGRESS_KEYS) if isinstance(progress, dict) else None,
        "errors": errors[:MAX_JOB_LIST],
        "error_count": len(errors),
        "result": _cut_lists(job.get("result")),
    }


def _cut_lists(value):
    if isinstance(value, dict):
        out = {}
        for key, item in value.items():
            out[key] = _cut_lists(item)
            if isinstance(item, list) and len(item) > MAX_JOB_LIST:
                out[f"{key}_total"] = len(item)
        return out
    if isinstance(value, list):
        return [_cut_lists(item) for item in value[:MAX_JOB_LIST]]
    return value


def keyword_paths(rows):
    """Each keyword with ``path``: its ancestors joined with `` / ``."""
    by_id = {row["id"]: row for row in rows}
    out = []
    for row in rows:
        names = []
        seen = set()
        cursor = row
        while cursor is not None and cursor["id"] not in seen:
            seen.add(cursor["id"])
            names.append(cursor["name"])
            cursor = by_id.get(cursor.get("parent_id"))
        entry = _pick(row, ("id", "name", "parent_id", "type"))
        entry["path"] = " / ".join(reversed(names))
        out.append(entry)
    return out


# -- the server -----------------------------------------------------------------

def build_server(client: VireoClient):
    """Build the MCP server whose tools call Vireo through ``client``."""
    server = MCPServer(SERVER_NAME, instructions=INSTRUCTIONS)
    _register_workflow_tools(server, client)
    _register_troubleshooting_tools(server, client)
    _register_catalog_tools(server, client)
    _register_library_tools(server, client)
    _register_search_tools(server, client)
    _register_photo_tools(server, client)
    _register_burst_tools(server, client)
    _register_focus_tools(server, client)
    _register_sheet_tools(server, client)
    _register_species_tools(server, client)
    _register_import_review_tools(server, client)
    _register_region_tools(server, client)
    _register_best_tools(server, client)
    _register_best_choice_tools(server, client)
    _register_representative_tools(server, client)
    _register_edit_tools(server, client)
    _register_save_tools(server, client)
    _register_export_tools(server, client)
    _register_process_tools(server, client)
    _register_write_tools(server, client)
    return server


WORKFLOW_GUIDES = (
    "vireo-import", "vireo-adjudicate-bursts", "vireo-export",
    "vireo-species-views", "vireo-audit-subjects", "vireo-troubleshoot",
)


def _workflow_guide(name):
    """Only read the guides shipped with this installation."""
    if name not in WORKFLOW_GUIDES:
        raise VireoError("Choose a guide from " + ", ".join(WORKFLOW_GUIDES))
    root = Path(getattr(sys, "_MEIPASS", Path(__file__).resolve().parents[1]))
    path = root / "skills" / name / "SKILL.md"
    try:
        text = path.read_text(encoding="utf-8")
    except (OSError, UnicodeError):
        return None  # Keep the diagnostic tools usable in an incomplete installation.
    return text.split("---\n", 2)[-1].strip()


def _register_workflow_tools(server, client):
    @server.tool(annotations=mcp_types.ToolAnnotations(read_only_hint=True))
    def get_workflow_guide(name: str | None = None) -> dict:
        """Read a built-in Vireo skill before a multi-step task. Omit name to list
        the guides for import, burst review, exports, species views, subject audits
        and troubleshooting. No catalog connection or separate installation needed."""
        if name is None:
            return {"guides": list(WORKFLOW_GUIDES)}
        guide = _workflow_guide(name)
        if not guide:
            raise VireoError("This guide is missing from the Vireo installation.")
        return {"name": name, "guide": guide}

    @server.tool(annotations=mcp_types.ToolAnnotations(read_only_hint=False, destructive_hint=False))
    def run_subject_audit(offset: int = 0, limit: int = 20) -> dict:
        """Run Audit > Subject evidence. Records the check time and finding count.
        Leaves photos and labels unchanged. Returns counts and a page from each of
        findings, review (Highlights candidates) and references. Each call reruns
        the check, so the result may change while processing. Limit 1–50 per group."""
        if offset < 0 or not 1 <= limit <= 50:
            raise VireoError("Use a nonnegative offset and a limit from 1 to 50.")
        report = client.get_json("/api/audit/subjects")
        reasons = ("unnamed", "stale_mask", "stale_score", "unverified_box")
        groups = ("findings", "review", "references")
        totals = {key: len(report[key]) for key in groups}
        end = offset + limit
        return {
            "totals": totals,
            "counts": {key: sum(bool(row.get(key)) for row in report["findings"]) for key in reasons},
            "next_offset": end if max(totals.values()) > end else None,
            **{key: report[key][offset:end] for key in groups},
        }


def _register_troubleshooting_tools(server, client):
    """Only return reviewed fields. No raw logs, traces, paths or catalog access here."""
    read_only = mcp_types.ToolAnnotations(read_only_hint=True)

    def snapshot(case_id):
        if len(case_id) != 32 or any(c not in "0123456789abcdef" for c in case_id):
            raise ToolError("Use the case reference from Troubleshoot in Vireo Jobs.")
        return client.get_json(f"/api/v1/troubleshooting/{case_id}")

    @server.tool(annotations=read_only)
    def get_error_context(case_id: str) -> dict:
        """Start a Vireo troubleshooting case from Jobs. Returns operation, outcome
        and environment with Vireo's troubleshooting guide. Use only the scoped
        diagnostic tools, never assume files are safe, and ask before taking action."""
        context = snapshot(case_id)["context"]
        guide = _workflow_guide("vireo-troubleshoot")
        if guide:
            context["troubleshooting_guide"] = guide
        return context

    @server.tool(annotations=read_only)
    def get_recent_errors(case_id: str) -> dict:
        """Error categories from the selected job's retained messages. These
        are keyword matches, not diagnoses. An empty list is inconclusive."""
        return {"clues": snapshot(case_id)["recent_errors"]}

    @server.tool(annotations=read_only)
    def get_job_logs(case_id: str) -> dict:
        """The case's recorded step statuses and error categories in plan order.
        Raw logs are private. An empty list means no steps were recorded."""
        return {"steps": snapshot(case_id)["job_logs"]}

    @server.tool(annotations=read_only)
    def get_system_health(case_id: str) -> dict:
        """Check current catalog, disk space, identification setup and ExifTool.
        These readings describe the running app now, not conditions at failure."""
        snapshot(case_id)

        def probe(path):
            try:
                return client.get_json(path)
            except VireoError:
                return {}

        status = probe("/api/system/catalog-health").get("status")
        disk = probe("/api/system/disk-health")
        models = probe("/api/models/status").get("classification", {})
        exif = probe("/api/exiftool/status")
        free = {}
        for key in ("catalog", "media", "models", "thumbnails"):
            space = disk.get(key) or {}
            size = space.get("free")
            free[key] = round(size / 1024**3, 1) if type(size) is int else None
        return {
            "catalog": status if status in ("ok", "failed", "busy", "timeout") else "unavailable",
            "free_gib": free,
            "classification_ready": models.get("ready") if type(models.get("ready")) is bool else None,
            "exiftool_available": exif.get("available") if type(exif.get("available")) is bool else None,
        }

    @server.tool(annotations=read_only)
    def prepare_issue_report(case_id: str) -> dict:
        """Prepare a sanitized public issue draft. Ask for expected behavior
        and reproduction steps, then let the user review in Help > Report an issue.
        Never posts to GitHub."""
        case = snapshot(case_id)
        context = case["context"]
        return {
            "title": f"{context['operation']} — {context['outcome']}",
            "body": case["summary"] + f"\nVireo {context['version']} on {context['os']}",
        }


def _register_library_tools(server, client):
    """Library queries require the caller to name a catalog and photo source."""
    read_only = mcp_types.ToolAnnotations(read_only_hint=True)

    @server.tool(annotations=read_only)
    def list_photo_views() -> dict:
        """List saved photo views with catalog, IDs, revisions and snapshot status."""
        data = client.get_json("/api/library/views")
        return {"catalog": data["catalog"], "views": [v for v in data["saved"] if not v["deleted"]]}

    @server.tool(annotations=read_only)
    def browse_photo_view(catalog: str, view_id: int, revision: int | None = None,
                          page: int = 1, per_page: int = 30) -> dict:
        """Read one page of a saved view. Supply its ID and revision from list_photo_views.
        Use view_id=0 without a revision to explicitly request All photos.
        No library changes. Offline photos are included.
        """
        if view_id < 0 or (view_id == 0) != (revision is None):
            raise VireoError("Choose All photos or provide a saved view ID and revision.")
        source = ({"saved_id": view_id, "revision": revision} if view_id else
                  {"view": {"version": 1, "source": {"kind": "library"}}})
        data = client.post_json("/api/library/resolve", {
            **source, "catalog": catalog, "page": page, "size": per_page, "stacks": False,
        })
        return {**_pick(data, ("saved", "page", "total", "available", "offline")),
                "photos": [_pick(row, ("id", "folder_id", "filename", "rating", "flag", "timestamp"))
                           for row in data["photos"]]}

    @server.tool(annotations=read_only)
    def list_library_folders() -> dict:
        """List configured library folders, their import policies, exclusions and last check.
        This does not walk the filesystem or run an import.
        """
        data = client.get_json("/api/library/folders")
        return {"catalog": data["catalog"], "folders": data["sources"]}


def _register_catalog_tools(server, client):
    """Status, library folders and collections."""

    @server.tool()
    def vireo_status() -> dict:
        """Whether Vireo is running, its app version and build commit,
        the library and how many photos it holds."""
        version = client.get_json("/api/v1/version")
        library = client.get_json("/api/catalog", {"include_folders": "0"})
        photos = client.get_json("/api/v1/photos", {"per_page": 1})
        out = {
            "running": True,
            "version": version.get("version"),
            "build_commit": version.get("build_commit"),
            "library": _pick(library, ("id", "name")),
            "photo_count": photos.get("total"),
        }
        return out

    @server.tool()
    def list_folders(query: str | None = None) -> dict:
        """Folders in the library with their ids, paths and photo
        counts. ``is_library_root`` marks a folder added as a library root.
        ``query`` keeps only folders whose path contains it
        (case-insensitive)."""
        rows = client.get_json("/api/folders")
        needle = (query or "").casefold()
        folders = [
            _pick(row, _FOLDER_KEYS) for row in rows
            if not needle or needle in (row.get("path") or "").casefold()
        ]
        for folder in folders:
            if "is_workspace_root" in folder:
                folder["is_library_root"] = folder["is_workspace_root"]
        return {"folders": folders, "total": len(folders)}

    @server.tool()
    def list_collections() -> dict:
        """Collections (saved filters and albums) in the library."""
        rows = client.get_json("/api/v1/collections")
        collections = []
        for row in rows:
            entry = _pick(row, _COLLECTION_KEYS)
            rules = row.get("rules")
            if isinstance(rules, str):
                with contextlib.suppress(ValueError):
                    rules = json.loads(rules)
            entry["rules"] = rules
            collections.append(entry)
        return {"collections": collections}


def _register_search_tools(server, client):
    """Finding keywords and photos."""

    @server.tool()
    def search_keywords(query: str = "", keyword_type: str | None = None, limit: int = 50) -> dict:
        """Find keywords (species, places, people, anything tagged) by a
        case-insensitive substring of the name, among the keywords used by
        photos in the library and their ancestors. Returns each
        with its ancestor ``path``. An empty query lists the top-level ones.
        ``keyword_type`` narrows to one keyword type (e.g. ``taxonomy``,
        ``location``, ``general``)."""
        rows = keyword_paths(client.get_json("/api/keywords"))
        needle = (query or "").casefold()
        matches = [
            row for row in rows
            if (needle in row["name"].casefold() if needle else row.get("parent_id") is None)
            and (keyword_type is None or row.get("type") == keyword_type)
        ]
        limit = max(1, min(limit, 500))
        return {"keywords": matches[:limit], "total_matches": len(matches)}

    @server.tool()
    def search_photos(
        folder_id: int | None = None,
        collection_id: int | None = None,
        keyword: str | None = None,
        rating_min: int | None = None,
        flag: str | None = None,
        color_label: str | None = None,
        date_from: str | None = None,
        date_to: str | None = None,
        sort: str = "date",
        page: int = 1,
        per_page: int = DEFAULT_PAGE_SIZE,
    ) -> dict:
        """Photos in the library matching the Browse filters.
        ``keyword`` matches a keyword name substring (a species name works);
        ``flag`` is ``none``, ``flagged`` or ``rejected``; dates are ISO
        (``2024-05-01``). Paged: ``total`` is the full match count."""
        per_page = max(1, min(per_page, MAX_PAGE_SIZE))
        data = client.get_json("/api/photos", {
            "folder_id": folder_id,
            "collection_id": collection_id,
            "keyword": keyword,
            "rating_min": rating_min,
            "flag": flag,
            "color_label": color_label,
            "date_from": date_from,
            "date_to": date_to,
            "sort": sort,
            "page": page,
            "per_page": per_page,
        })
        return {
            "photos": summarize_photos(client, data.get("photos", [])),
            "total": data.get("total"),
            "page": data.get("page"),
            "per_page": data.get("per_page"),
        }

    @server.tool()
    def find_photos_by_text(
        query: str,
        limit: int = 20,
        folder_id: int | None = None,
        collection_id: int | None = None,
    ) -> dict:
        """Search photos by describing them (CLIP text search over the
        active model's embeddings). ``reason`` explains an empty result the
        model cannot serve (no model, no embeddings, a classifier without
        text search)."""
        data = client.get_json("/api/photos/search", {
            "q": query,
            "limit": max(1, min(limit, MAX_PAGE_SIZE)),
            "folder_id": folder_id,
            "collection_id": collection_id,
        })
        items = [item for item in data.get("results", []) if isinstance(item, dict)]
        summaries = summarize_photos(client, [item.get("photo") or {} for item in items])
        results = []
        for item, entry in zip(items, summaries, strict=True):
            entry.update({k: v for k, v in item.items() if k != "photo"})
            results.append(entry)
        out = {
            "results": results,
            "total_matches": data.get("total_matches"),
            "model_used": data.get("model_used"),
        }
        if data.get("reason"):
            out["reason"] = data["reason"]
        return out


def _register_photo_tools(server, client):
    """One photo: its detail, its pixels and its burst."""

    @server.tool()
    def get_photo(photo_id: int, include_exif: bool = False) -> dict:
        """One photo in full: file paths, keywords, species, location,
        detections, exposure settings, quality fields and the analysis
        readiness behind them (quality_analyzed, analysis_status,
        analysis_reasons, analysis_explanation, quality_preliminary).
        ``include_exif`` adds the complete EXIF dump."""
        photo = client.get_json(f"/api/photos/{photo_id}")
        pid = photo.get("id", photo_id)
        return photo_detail(photo, include_exif, fetch_readiness(client, [pid]).get(pid))

    @server.tool()
    def view_photo(photo_id: int, view: str = "preview", detection_id: int | None = None) -> Image:
        """Look at a photo. ``view`` is ``preview`` (the frame at 1920 px,
        for composition, pose and light), ``thumbnail`` (small and fast, for
        composition only), ``source`` (the whole upright frame without
        edits, for choosing a focus_crop center) or ``subject`` (the
        detected animal cropped from the frame, for identification). Supply ``detection_id`` for
        the exact subject from get_species_evidence; it is valid only with
        view="subject". Subject crops are identification views; use focus_crop to
        judge focus."""
        if detection_id is not None and view != "subject":
            raise VireoError("detection_id requires view='subject'")
        if view == "preview":
            content_type, body = client.get_bytes(
                f"/photos/{photo_id}/preview", {"size": PREVIEW_SIZE}
            )
        elif view == "source":
            content_type, body = client.get_bytes(
                f"/photos/{photo_id}/preview", {"size": PREVIEW_SIZE, "view": "source"}
            )
        elif view == "thumbnail":
            content_type, body = client.get_bytes(f"/thumbnails/{photo_id}.jpg")
        elif view == "subject":
            content_type, body = client.get_bytes(
                f"/photos/{photo_id}/crop", {"detection_id": detection_id}
            )
        else:
            raise VireoError("view must be 'preview', 'thumbnail', 'source' or 'subject'")
        fmt = "png" if "png" in (content_type or "") else "jpeg"
        return Image(data=body, format=fmt)


def _list_bursts(client, folder_id, reasons, unflagged_only, offset, limit):
    """Count across the folder while keeping only the requested filtered page."""
    path = f"/api/v1/folders/{folder_id}/bursts"
    counts: dict[str, int] = {}
    matching = 0
    page = []
    summary = None
    start = 0
    while True:
        data = client.get_json(path, {"offset": start, "limit": MAX_BURST_PAGE})
        current = _pick(data, ("workspace_id", "folder", "photo_count", "coverage", "burst_count", "photos_in_bursts"))
        if summary is not None and summary != current:
            raise VireoError("The library or folder changed during burst listing. List the bursts again.")
        summary = current
        for item in data["bursts"]:
            codes = _burst_reasons(item)
            for code in codes:
                counts[code] = counts.get(code, 0) + 1
            if reasons and reasons.isdisjoint(codes):
                continue
            if unflagged_only and not _burst_unflagged(item):
                continue
            if offset <= matching < offset + limit:
                page.append(_burst_entry(item))
            matching += 1
        start = data.get("next_offset")
        if start is None:
            break
    summary.pop("workspace_id", None)
    end = offset + len(page)
    return {
        **summary,
        "reason_counts": counts,
        "matching": matching,
        "offset": offset,
        "next_offset": end if end < matching else None,
        "bursts": page,
    }


def _register_burst_tools(server, client):
    """Walking a folder's bursts and reading their rankings."""
    read_only = mcp_types.ToolAnnotations(read_only_hint=True)

    @server.tool(annotations=read_only)
    def list_bursts(
        folder_id: int, reasons: list[str] | None = None, unflagged_only: bool = False,
        offset: int = 0, limit: int = DEFAULT_BURST_PAGE,
    ) -> dict:
        """The bursts in one folder (not its subfolders), and why each needs
        a reviewer. Pass a burst's ``seed_photo_id`` to ``burst`` to see its
        frames. ``coverage`` says how many of the folder's photos have each
        kind of analysis, and ``reason_counts`` counts bursts by reason.

        ``reasons`` keeps bursts with any of these codes:
        unanalyzed_frames (some frames have no current quality analysis),
        close_call (the top two are nearly as sharp), no_eye_located,
        subject_touches_edge, multiple_subjects (the wrong animal may have
        been scored), all_rejected, invalid_subject_mask,
        subject_region_differs_from_neighbors (a frame was measured on another
        region than the frames around it and is not ranked).
        positive_keep_not_validated is on every ranked burst, because Vireo
        names no keeper itself. A burst's reasons and flags describe the
        ``ranked_frames`` (at most 120) of its ``frames``. ``unflagged_only``
        keeps bursts whose ranked frames have no pick or reject yet; list every
        page first, since a burst that gains a flag moves the offsets.

        ``limit`` is at most 200; ``next_offset`` continues the list. Every
        call walks the whole folder in batches to count review reasons, so
        prefer a long page.
        """
        unknown = sorted(set(reasons or ()) - set(BURST_REASONS))
        if unknown:
            raise VireoError(f"unknown reasons {unknown}; use any of {list(BURST_REASONS)}")
        return _list_bursts(client, folder_id, set(reasons or ()), unflagged_only,
                            max(0, offset), max(1, min(limit, MAX_BURST_PAGE)))

    @server.tool(annotations=read_only)
    def burst(
        photo_id: int, max_photos: int = DEFAULT_RANKED_FRAMES,
        offset: int = 0, limit: int = DEFAULT_FRAME_PAGE, order: str = "rank",
    ) -> dict:
        """The burst of frames shot around a photo, ranked by Vireo's
        quality analysis. A provisional ranked candidate still needs manual
        review; ranking alone does not establish an automatic keeper. A frame
        ranks only when its analysis is complete, its subject is where its
        neighbors have theirs and its mask is no fragment next to theirs: each
        frame has selection_eligible, analysis_status and analysis_reasons.

        ``review_reasons`` says why the ranking should not be taken at face
        value, ``coverage`` how many frames have each kind of analysis.
        ``scored`` is false, with ``unscored_reason``, when no ranking was
        possible; the frames are then listed unranked.

        The ranking, ``coverage`` and ``review_reasons`` cover up to
        ``max_photos`` frames around the photo (default 120), and ``count``
        says how many. To compare every frame, pass ``burst_photo_count``
        as ``max_photos`` if it exceeds ``count``.
        Set order="sequence" to inspect adjacent full frames for changes in
        pose, prey or interaction. Identify the two frames showing the change.
        The default order is rank, unranked last; ``next_offset`` continues."""
        if order not in {"rank", "sequence"}:
            raise VireoError("order must be rank or sequence")
        data = client.get_json(
            f"/api/v1/photos/{photo_id}/burst-evidence", {"max_photos": max_photos},
        )
        cards = data.get("cards") or []
        if order == "sequence":
            positions = {pid: i for i, pid in enumerate(data["photo_ids"])}
            cards = sorted(cards, key=lambda card: positions[card["id"]])
        offset, limit = max(0, offset), max(1, min(limit, MAX_BURST_PAGE))
        page = cards[offset:offset + limit]
        more = offset + len(page) < len(cards)
        return {
            **_pick(data, _BURST_KEYS),
            "review_reasons": (data.get("ambiguity") or {}).get("reasons") or [],
            "offset": offset,
            "next_offset": offset + len(page) if more else None,
            "frames": [_burst_frame(card) for card in page],
        }


def _register_focus_tools(server, client):
    """Unresized pixels for judging focus."""

    @server.tool(annotations=mcp_types.ToolAnnotations(read_only_hint=True))
    def focus_crop(
        photo_id: int, center_x: float | None = None, center_y: float | None = None,
        size: int = DEFAULT_FOCUS_SIZE, source: str = "auto", mask: bool = False,
        detection_id: int | None = None, prefer_eye: bool = False,
    ) -> list:
        """Unresized pixels around the animal, for judging focus. Returns
        facts about the crop, then the image. Read ``notes`` first: they say
        when the crop misses the head or shows a downsized copy.

        By default the crop centers on the head when the analysis located
        it, then on the eye Process located for the photo when it lies on
        the subject's mask (basis ``photo_eye``), otherwise on the subject box.
        When that box is missing, weak or very broad, the camera focus point
        (basis ``autofocus``) can guide an unmasked inspection. It may miss
        the animal. Set prefer_eye to center on a verified
        eye when available. Check the returned basis for the actual region. To aim it, give ``center_x`` and
        ``center_y`` as fractions (0 to 1) of the unedited frame, which
        view_photo(view="source") shows; the edited preview may be cropped or
        rotated. ``detection_id`` picks another animal in the photo.
        ``size`` is the crop's side in pixels (128 to 1024). ``source`` is
        ``auto``, ``working`` or ``original``. ``mask`` darkens everything
        outside the subject mask, to show which animal was scored.
        """
        if (center_x is None) != (center_y is None):
            raise VireoError("give both center_x and center_y")
        if center_x is not None and detection_id is not None:
            raise VireoError("give a center or a detection_id, not both")
        headers, body = client.get_with_headers(f"/api/v1/photos/{photo_id}/focus-crop", {
            "size": size,
            "source": source,
            "center": None if center_x is None else f"{center_x},{center_y}",
            "mask": "1" if mask else None,
            "detection_id": detection_id,
            # The route reads a bare detection_id as a request for saved
            # comparison evidence; the head basis inspects any animal.
            "basis": "head" if detection_id is not None or prefer_eye else None,
            "anchor": "eye" if prefer_eye else None,
        })
        return [focus_crop_facts(headers), Image(data=body, format="jpeg")]


def contact_sheet_facts(headers):
    """What a contact sheet shows, from its ``X-Vireo-Contact-Sheet`` header."""
    try:
        facts = json.loads(headers.get(CONTACT_SHEET_HEADER) or "")
        cells = facts["cells"]
    except (ValueError, KeyError, TypeError):
        raise VireoError(OUTDATED_APP_MESSAGE.format(what="describe a contact sheet")) from None
    notes = []
    for cell in cells:
        where = f"Cell {cell.get('position')} (photo {cell.get('photo_id')})"
        if cell.get("status") != "ok":
            notes.append(f"{where} has no image: {cell.get('note')}.")
        elif cell.get("note"):
            notes.append(f"{where}: {cell['note']}.")
    notes.append("Cells are downsized. Judge focus with focus_crop, not from this sheet.")
    return {**facts, "notes": notes}


def _register_sheet_tools(server, client):
    """Several photos drawn into one image."""

    @server.tool(annotations=mcp_types.ToolAnnotations(read_only_hint=True))
    def contact_sheet(
        photo_ids: list[int], view: str = "subject", columns: int | None = None, labels: bool = True,
    ) -> list:
        """Up to 12 photos in one image, for comparing candidates without a
        call per photo. Returns facts about the sheet, then the image. Read
        ``cells`` and ``notes`` first: each cell has its ``position`` (the
        number drawn on it, in the order of ``photo_ids``), ``photo_id``,
        ``status`` (``ok``, or ``unavailable`` when the cell holds words
        because no image could be made), ``shown`` (``subject`` or ``frame``),
        ``pixels`` (``preview`` or ``unedited_frame``) and a ``note``.

        ``view`` is ``subject`` (the primary animal cropped from the frame,
        with the whole frame inset in the corner and the crop outlined on it;
        a photo without a detection shows the whole frame with a detail on
        the right when the camera recorded an autofocus point),
        ``frame`` (display preview with saved edits) or ``source`` (upright
        unedited frame, never replaced by an edited preview). Use ``source``
        to check poses and wingtips before cropping. ``columns`` is 1 to 6.
        Turning off ``labels`` hides the id, filename, flag and rating under
        each cell. Use it to narrow many candidates, then view_photo and
        focus_crop on the finalists."""
        ids = list(dict.fromkeys(photo_ids))
        if not ids:
            raise VireoError("photo_ids must name at least one photo")
        if len(ids) > MAX_SHEET_PHOTOS:
            raise VireoError(
                f"A contact sheet holds at most {MAX_SHEET_PHOTOS} photos; call it again for the rest."
            )
        if view not in ("subject", "frame", "source"):
            raise VireoError("view must be 'subject', 'frame' or 'source'")
        headers, body = client.get_with_headers("/api/v1/photos/contact-sheet", {
            "photo_ids": ",".join(str(pid) for pid in ids),
            "view": view,
            "columns": columns,
            "labels": None if labels else "0",
        })
        return [contact_sheet_facts(headers), Image(data=body, format="jpeg")]


def _species_assignment_payload(photo_ids, species, provenance):
    """Require attributed evidence on the agent's reviewed-assignment path."""
    reviewer = provenance.get("reviewer")
    if not isinstance(reviewer, str) or not reviewer.strip():
        raise VireoError("provenance.reviewer must identify the actual reviewer")
    method = provenance.get("method")
    if not isinstance(method, str) or method not in {"direct_visual", "adjacent_frames"}:
        raise VireoError("provenance.method must be direct_visual or adjacent_frames after reviewing evidence")
    if not any(isinstance(provenance.get(key), str) and provenance[key].strip()
               for key in ("reason", "evidence_source")):
        raise VireoError("provenance.reason or evidence_source must describe the identification evidence")
    return {"photo_ids": photo_ids, "source_photo_ids": photo_ids,
            "species": species, "provenance": provenance, "add": True,
            "preserve_existing_provenance": True, "preserve_keyword_metadata": True,
            "response_mode": "compact"}


def _register_import_review_tools(server, client):
    """Report work separately from photo edits and image delivery."""
    path = "/api/v1/review/imports"

    @server.tool(annotations=mcp_types.ToolAnnotations(read_only_hint=False, destructive_hint=False))
    def start_import_review(expected_catalog_id: int, run_key: str, collection_ids: list[int],
                            tasks: list[str]) -> dict:
        """Start or resume local effort tracking for recorded imports, without editing photos.

        Choose a stable run_key, e.g. import-123, and tasks quality, species or both.
        Include all recovery collection IDs on the first call. The union is frozen.
        Reuse this key and scope after interruption. Save the returned revision.
        """
        return client.post_json(path, dict(expected_workspace_id=expected_catalog_id, run_key=run_key,
                                           collection_ids=collection_ids, tasks=tasks))

    @server.tool(annotations=mcp_types.ToolAnnotations(read_only_hint=False, destructive_hint=False))
    def report_import_review(expected_catalog_id: int, run_key: str, expected_revision: int,
                             request_id: str, task: str, activity: str, photo_ids: list[int]) -> dict:
        """Report agent work on 1–500 photos for quality or species. No photo edits.

        Use decide for judgments including unchanged, defer or unresolved for open cases,
        inspect for a look without a decision, audit for a post-decision check. Each
        counts one look per photo. Use assist for dependent decisions without a look,
        approve_batch only for unchanged Vireo proposals without individual judgment,
        reopen for withdrawn decisions and unknown for missing attribution. Include
        all assessed frames of sheets. Reuse request_id only to retry the same report.
        Save the returned revision. On a conflict read the latest report and reconcile.
        """
        return client.post_json(path + "/activity", dict(
            expected_workspace_id=expected_catalog_id, run_key=run_key, expected_revision=expected_revision,
            request_id=request_id, task=task, actor="agent", activity=activity, photo_ids=photo_ids,
        ))

    @server.tool(annotations=mcp_types.ToolAnnotations(read_only_hint=True))
    def get_import_review(expected_catalog_id: int, run_key: str | None = None,
                          before: int | None = None) -> dict:
        """Read reported review effort for one run or recent runs in this library.

        Omit run_key for history. Pass next_before as before for older runs.
        Counts are explicit reports, including no-change judgments. Missing work
        remains pending. Compare rates only at similar coverage and task scope.
        """
        return client.get_json(path, dict(expected_workspace_id=expected_catalog_id,
                                          run_key=run_key, before=before))

    @server.tool(annotations=mcp_types.ToolAnnotations(read_only_hint=True))
    def get_import_review_queue(expected_catalog_id: int, run_key: str, task: str,
                                show: str = "open", limit: int = 10, cursor: str | None = None,
                                group_key: str | None = None, proposals: bool = False) -> dict:
        """Resume quality or species review without reimporting or reporting inspections.

        Choose open, ready, blocked or all. Pages contain 1–50 whole groups.
        Use next_cursor for more. Refresh from the start after reports or changes.
        Pass one group's key as group_key for every frame, comparison evidence,
        uncertainty, retryable IDs and the saved catalog state. Completed frames
        are context only. Check changed fields before reporting a new decision.
        Set proposals=true with a whole group to match animals in original frames.
        Track members are provisional. Never transfer labels solely from a track.
        Suggestions always require review. Never infer absence from a missing subject.
        """
        params: dict[str, object] = dict(expected_workspace_id=expected_catalog_id, run_key=run_key, task=task)
        if group_key is not None:
            params.update(group_key=group_key, proposals=int(proposals))
        else:
            params.update(show=show, limit=limit, cursor=cursor)
        return client.get_json(path + "/queue", params)

    _register_import_proposals(server, client, path)


def _register_import_proposals(server, client, path):
    """Import policy, review receipts and targeted analysis recovery."""
    @server.tool(annotations=mcp_types.ToolAnnotations(read_only_hint=False, destructive_hint=False))
    def prepare_import_proposal(expected_catalog_id: int, run_key: str, action: str, group_key: str,
                                blind: bool = True) -> dict:
        """Freeze a species, pick or reject proposal before reviewing a complete group.

        Blind returns a token only. Avoid opening suggestions during blind evaluation.
        Set blind=false to preview exact changes, remaining review IDs and audit samples.
        No edits or review credit. Empty changes require individual review.
        """
        return client.post_json(path + "/proposals", dict(
            expected_workspace_id=expected_catalog_id, run_key=run_key, action=action,
            group_key=group_key, operation="observe" if blind else "preview"))

    @server.tool(annotations=mcp_types.ToolAnnotations(read_only_hint=False, destructive_hint=False))
    def inspect_import_proposal(expected_catalog_id: int, run_key: str, token: str,
                                photo_id: int | None = None, result: str | None = None,
                                expected_revision: int | None = None) -> dict:
        """Reveal a saved proposal after review, or record a real audit inspection.

        For audits include photo_id, expected_revision and one of ok, incorrect,
        wrong_subject, lost_keeper or uncertain. Problems pause the action and reopen
        the photo. Use the ordinary guarded undo separately to revert an edit.
        """
        body: dict[str, object] = dict(expected_workspace_id=expected_catalog_id, run_key=run_key, token=token, operation="reveal")
        if any(v is not None for v in (photo_id, result, expected_revision)):
            body.update(operation="audit", actor="agent", photo_id=photo_id, result=result,
                        expected_revision=expected_revision)
        return client.post_json(path + "/proposals", body)

    @server.tool(annotations=mcp_types.ToolAnnotations(read_only_hint=False, destructive_hint=False))
    def apply_import_proposal(expected_catalog_id: int, run_key: str, token: str, mode: str) -> dict:
        """Apply the exact preview of eligible species additions in assist or automatic mode.

        Requires authorization for the shown batch or an active photographer policy.
        Retry the same token after interruption. Never submit a second activity report.
        Verify pending sidecars and inspect audit samples. No flag changes.
        """
        return client.post_json(path + "/apply", dict(expected_workspace_id=expected_catalog_id,
                                run_key=run_key, token=token, mode=mode, actor="agent"))

    @server.tool(annotations=mcp_types.ToolAnnotations(read_only_hint=False, destructive_hint=False))
    def retry_import_review_analysis(expected_catalog_id: int, run_key: str, task: str, group_key: str,
                                      evidence_version: str, photo_ids: list[int]) -> dict:
        """With authorization, retry missing analysis on 1–200 selected retryable IDs.

        Use the group's evidence.version. Runs detection, segmentation or quality
        only as needed. Never retries imports or changes flags or labels. Wait
        with get_job and refresh the queue. Inspect persistent failures before
        another attempt.
        """
        return client.post_json("/api/v1/photos/analysis-retry", dict(
            expected_workspace_id=expected_catalog_id, photo_ids=photo_ids,
            import_review=dict(run_key=run_key, task=task, group_key=group_key, evidence_version=evidence_version),
        ))


def _register_species_tools(server, client):
    """Identification evidence and deliberate, token-guarded additive edits."""

    @server.tool(annotations=mcp_types.ToolAnnotations(read_only_hint=True))
    def get_species_evidence(photo_ids: list[int]) -> dict:
        """Read identification evidence for 1–100 exact, unique photo IDs.

        Includes every subject's model candidates and uncertainty, bound crop
        URLs, saved assignment provenance, current species-list defaults and
        stored run sources. Candidate selections are unverified predictions;
        they do not establish continuity or authorize group-wide propagation.
        No analysis, classification, keyword or flag writes are performed.
        """
        return client.post_json("/api/photos/species-evidence", {"photo_ids": photo_ids})

    @server.tool(annotations=mcp_types.ToolAnnotations(read_only_hint=True))
    def list_assignment_conflicts() -> dict:
        """List saved species assignments with outstanding conflicts in the library."""
        return client.get_json("/api/species/assignment-conflicts")

    @server.tool(annotations=mcp_types.ToolAnnotations(read_only_hint=False, destructive_hint=True))
    def review_species_assignment(photo_id: int, keyword_id: int, observed_catalog_id: int,
                                  review_version: str, action: str, reviewer: str, reason: str,
                                  evidence_source: str, species: str | None = None) -> dict:
        """Report or resolve conflicting evidence on one saved assignment, with Undo.

        Use the review_catalog_id and assignment review_version from get_photo.
        Report with action='report'. Resolve with 'retain', 'remove', or 'amend'
        and a replacement species. Attribute the decision to the actual reviewer.
        """
        return client.post_json(f"/api/photos/{photo_id}/species/{keyword_id}/review", {
            "observed_workspace_id": observed_catalog_id, "review_version": review_version,
            "action": action, "reviewer": reviewer, "reason": reason, "evidence_source": evidence_source,
            "species": species,
        })

    @server.tool(annotations=mcp_types.ToolAnnotations(read_only_hint=True))
    def preview_species_assignment(photo_ids: list[int], species: str, provenance: dict) -> dict:
        """Preview adding one reviewed species to exact photo IDs, without writing.

        provenance requires method (direct_visual or adjacent_frames for a
        visual review), reviewer and evidence: reason, evidence_source and
        supporting_photo_ids. Model predictions remain suggestions until reviewed.
        A selection may span cached encounters. Inspect every proposed
        addition or removal before applying the selection as one decision.
        """
        body = _species_assignment_payload(photo_ids, species, provenance)
        return client.post_json("/api/encounters/species", {**body, "preview": True})

    @server.tool(annotations=mcp_types.ToolAnnotations(read_only_hint=False, destructive_hint=False))
    def apply_species_assignment(
        photo_ids: list[int], species: str, provenance: dict, preview_token: str,
    ) -> dict:
        """Apply the exact previously inspected species preview, with Undo.

        Reuse unchanged photo IDs, species and provenance from the preview.
        A stale token returns a conflict; obtain and inspect a fresh preview.
        Adds the species without removing existing labels, changing flags or
        extending to encounter siblings. Read back species_assignments afterward.
        """
        if not preview_token:
            raise VireoError("preview_token from preview_species_assignment is required")
        body = _species_assignment_payload(photo_ids, species, provenance)
        return client.post_json("/api/encounters/species", {**body, "preview_token": preview_token})


def _register_region_tools(server, client):
    """Subject verdicts: reject a detector box as background, or retain it again."""

    # Destructive: either tool can withdraw a reviewer's keep, which deletes
    # the region's unreviewed predictions.
    @server.tool(annotations=mcp_types.ToolAnnotations(read_only_hint=False, destructive_hint=True))
    def reject_region(detection_id: int, reason: str, source: str | None = None) -> dict:
        """Reject one detected region as not an animal, after viewing it.

        Only for a region you inspected with view_photo(view="subject",
        detection_id=...) and the frame and found to hold no animal (a
        stump, branch or rock the detector boxed and the classifier then
        ranked species inside). The region's predictions stop counting as
        evidence in every library, review and grouping; nothing is
        deleted, the photo's next box becomes primary, and Vireo records
        one Undo step with your ``reason`` (required) and ``source``.
        This neither tags a species nor touches any other photo.

        One case deletes: a person or vehicle region a reviewer had kept
        as an animal goes back to the detector's label, and its
        unreviewed species predictions are removed. The result then
        carries ``predictions_removed`` and a ``notice`` to pass on.
        """
        if not isinstance(reason, str) or not reason.strip():
            raise VireoError("reason must say what the region actually shows")
        body = {"verdict": "not_animal", "reason": reason}
        if source:
            body["source"] = source
        return _verdict_result(client.post_json(f"/api/detections/{detection_id}/subject-verdict", body))

    @server.tool(annotations=mcp_types.ToolAnnotations(read_only_hint=False, destructive_hint=True))
    def restore_region(detection_id: int, reason: str | None = None, source: str | None = None) -> dict:
        """Retain a previously rejected region as a subject again (one Undo step).

        On a person or vehicle region a reviewer had kept as an animal this
        takes the keep back instead: the region returns to the detector's
        label and its unreviewed species predictions are removed
        (``predictions_removed`` and ``notice`` in the result).
        """
        body: dict[str, str | None] = {"verdict": None}
        if reason:
            body["reason"] = reason
        if source:
            body["source"] = source
        return _verdict_result(client.post_json(f"/api/detections/{detection_id}/subject-verdict", body))


def _verdict_result(data):
    """Say what changed, with the photo's remaining and rejected regions."""
    subjects = data.get("subjects") or {}
    return {
        **_pick(data, ("photo_id", "detection_id", "verdict", "previous_verdict", "changed",
                       "predictions_removed", "notice", "warning")),
        "primary_detection_id": subjects.get("primary_detection_id"),
        "retained_detection_ids": [s["id"] for s in subjects.get("subjects", [])],
        "rejected_detection_ids": [s["id"] for s in subjects.get("rejected", [])],
    }


def _date_rules(date_from, date_to):
    """A universal-filter rule tree for an ISO date range, or None."""
    if date_from and date_to:
        return [{"field": "timestamp", "op": "between", "value": [date_from, date_to]}]
    if date_from:
        return [{"field": "timestamp", "op": ">=", "value": date_from}]
    if date_to:
        return [{"field": "timestamp", "op": "<=", "value": date_to}]
    return None


def _register_best_tools(server, client):
    """Listing the best photos of each species in a scope."""

    @server.tool(annotations=mcp_types.ToolAnnotations(read_only_hint=True))
    def best_of_each_species(
        folder_id: int | None = None,
        collection_id: int | None = None,
        date_from: str | None = None,
        date_to: str | None = None,
        species: str | None = None,
        per_species: int = 1,
        include_unconfirmed: bool = False,
        distinct_bursts: bool = False,
    ) -> dict:
        """The best photos of each species in a folder (a trip), a
        collection, an ISO date range (``2025-01-01`` to ``2025-12-31`` for a
        year) or, with no scope, the whole library; scopes combine.

        Each species lists ``per_species`` photos, best first, and a
        ``decision`` for the first one: ``kind`` (``highlight``, ``tie``,
        ``pick``, ``score``, ``unanalyzed``), who chose it and why,
        ``tied_photo_ids`` for a tie and ``contender_ids`` (every highlight
        of the species here, best first). ``meta`` counts the species led by
        a settled highlight (``highlighted``), the ones that need a
        comparison and the ones Vireo guessed. Species held only
        by an unconfirmed prediction are left out and counted in
        ``meta.unconfirmed_species_omitted`` unless ``include_unconfirmed``.

        Photos in an offline folder (an unmounted drive) are never
        listed. ``meta.missing_folders`` says what that left out:
        ``photo_count``, the ``folders``, the confirmed ``species`` on those
        photos that are nowhere in the list, and a ``note`` to pass on to
        the user. When ``photo_count`` is not 0 the list is incomplete; say
        so. Each species' ``missing_folder_photo_count`` counts its own
        photos there, any of which could be its best.

        ``distinct_bursts`` lists only the best-ranked frame of each burst,
        so ``per_species`` photos are that many different moments rather
        than frames of one burst. Each photo then carries
        ``burst_frame_count`` (frames of the species in its burst, itself
        included) and ``burst_frame_ids`` (the others, best first), and each
        species ``distinct_photo_count``.
        """
        rules = _date_rules(date_from, date_to)
        return client.get_json("/api/species-best", {
            "folder_id": folder_id,
            "collection_id": collection_id,
            "rules": json.dumps(rules) if rules else None,
            "species": species,
            "per_species": per_species,
            "include_unconfirmed": "1" if include_unconfirmed else None,
            "distinct_bursts": "1" if distinct_bursts else None,
        })


def _register_best_choice_tools(server, client):
    """Recording which photo of a species is the best."""

    @server.tool(annotations=mcp_types.ToolAnnotations(read_only_hint=False, destructive_hint=False))
    def choose_best_photo(
        species: str,
        photo_id: int,
        reason: str,
        over: list[int] | None = None,
        folder_id: int | None = None,
        collection_id: int | None = None,
        date_from: str | None = None,
        date_to: str | None = None,
        source: str | None = None,
    ) -> dict:
        """Record that ``photo_id`` is the best photo of ``species`` among
        photos you compared, after viewing them at full detail.

        The photo becomes a highlight of the species, ahead of the photos
        named. ``over`` lists the photo ids it beat. Without ``over``, it
        goes ahead of every other highlight of the species in the scope given
        (folder, collection, dates; none means the whole library). Send
        ``over`` or a scope, not both.

        A highlight leads its species across the whole library and on
        published websites, so comparing one trip's frames is not enough.
        Vireo refuses the choice and saves nothing while the library holds
        strong photos from other days that it was not compared with, and
        names their ids. View those (contact_sheet, then focus_crop), then
        send the choice again with them in ``over``, choose the better one
        instead, or record nothing. For the best frames of a trip alone, use
        set_flag.

        The photo must already carry the
        species as a confirmed identification. ``reason`` (required, up to
        300 characters) says what made it the best and ``source`` (up to 60)
        who decided. Both are shown with the photo wherever it leads.
        When mentioning a photo in the reason, use its ID in a reference
        like "Sharper eye than [photo:123]". Highlights shows its current
        filename and opens the photo when clicked.
        ``superseded`` lists older comparisons this choice reversed.
        """
        if not isinstance(reason, str) or not reason.strip():
            raise VireoError("reason must say what makes this photo the best")
        body: dict[str, object] = {
            "species": species, "photo_id": photo_id, "reason": reason, "check_library": True,
        }
        if over is not None:
            body["over"] = over
        if folder_id is not None:
            body["folder_id"] = folder_id
        if collection_id is not None:
            body["collection_id"] = collection_id
        rules = _date_rules(date_from, date_to)
        if rules:
            body["rules"] = rules
        if source:
            body["source"] = source
        data = client.post_json("/api/species-best/choose", body)
        return _pick(data, ("choice_id", "species", "photo_id", "over", "source", "reason", "superseded"))


def _register_representative_tools(server, client):
    read_only = mcp_types.ToolAnnotations(read_only_hint=True)
    write = mcp_types.ToolAnnotations(read_only_hint=False, destructive_hint=False)

    @server.tool(annotations=write)
    def start_representative_review(species: str) -> dict:
        """Ask Vireo to compare one confirmed species across the active catalog.

        This can take minutes and replaces old suggestions for that species.
        Follow job_id with get_job, then use get_representative_review.
        No choice is accepted and no photo is published.
        """
        if not species.strip():
            raise VireoError("Enter a confirmed species name.")
        return client.post_json("/api/representatives/review", {"species": species.strip()})

    @server.tool(annotations=read_only)
    def get_representative_review(species: str) -> dict:
        """Read Vireo's pending and approved pairs, reasons, tradeoffs and weights.

        A close call or missing evidence can leave the list empty. Focus is
        meaningful only if measured is true on both photos. Face and pose
        require both eyes to be located, one on each animal. Visibility
        estimates the unobstructed body in the final crop. Use view_photo and
        focus_crop to check uncertain results.
        """
        name = species.strip().casefold()
        if not name:
            raise VireoError("Enter a confirmed species name.")
        data = client.get_json("/api/representatives", {"species": species.strip()})
        result = _pick(data, ("catalog", "published", "automatic", "examples", "weights", "active"))
        result["excluded"] = any(item.casefold() == name for item in data["excluded"])
        for key in ("pending", "approved"):
            result[key] = [pair for pair in data[key] if pair["species"].casefold() == name]
        return result

    @server.tool(annotations=write)
    def record_representative_preference(
        catalog: int, species: str, preferred: int, other: int, reason: str,
        user_confirmed: bool, criterion: str | None = None,
    ) -> dict:
        """Record the photographer's explicit choice between two confirmed photos.

        Use catalog from get_representative_review. Set user_confirmed only
        for a choice made by the photographer. Never submit an agent's own
        ranking. Give their reason in up to 500 characters. If they named a
        particular quality, use its key from weights, e.g. visibility for a
        less obstructed body. Otherwise omit criterion. Reversing a pair
        replaces its vote. This affects future reviews and exports, leaves
        Highlights alone and does not publish anything.
        """
        return client.post_json("/api/representatives/preference", {
            "catalog": catalog, "species": species, "preferred": preferred, "other": other,
            "reason": reason, "user_confirmed": user_confirmed, "criterion": criterion,
        })


def _register_edit_tools(server, client):
    """Reading, suggesting and looking at edits; none of these saves anything."""
    read_only = mcp_types.ToolAnnotations(read_only_hint=True)

    @server.tool(annotations=read_only)
    def get_edit(photo_id: int) -> dict:
        """The photo's saved edit and its virtual copies and snapshots.
        ``recipe`` is null when the photo is unedited."""
        data = client.get_json(f"/api/photos/{photo_id}/edit-recipe")
        versions = client.get_json(f"/api/photos/{photo_id}/versions").get("versions") or []
        return {
            **_pick(data, ("photo_id", "recipe")),
            "versions": [_pick(v, ("id", "name", "kind", "recipe")) for v in versions],
        }

    @server.tool(annotations=read_only)
    def suggest_crop(
        photo_id: int, margin: float = 0.35, aspect: str = "auto", detection_id: int | None = None,
        subject_box: dict | None = None,
    ) -> dict:
        """A crop around one animal, as a recipe ``crop`` (fractions of the
        unedited upright frame). ``margin`` is the padding on each side as a
        fraction of the animal's box, ``aspect`` is ``auto`` (prefers 3:2 or 4:5) or
        ``W:H``, and ``detection_id`` picks an animal other than the primary.
        Check the entire animal against view_photo(view="source") before
        using any crop. subject_cut only tests the supplied or detected box,
        which can miss outstretched wings even when review_reasons is empty.
        A nested_focus_box means a smaller box covers the camera
        focus point too. Inspect focus_candidate for missing tails or wings.
        Pass a corrected subject_box (x, y, w, h) instead of detection_id to
        frame it without changing the detection, mask or tone metering.
        ``output_pixels`` is about the size an export would have."""
        data = client.get_json(f"/api/photos/{photo_id}/subject-crop", {
            "margin": margin, "aspect": aspect, "detection_id": detection_id,
            "subject_box": json.dumps(subject_box) if subject_box is not None else None,
        })
        if subject_box is not None and data.get("subject_box") != subject_box:
            raise VireoError("This Vireo version did not apply the supplied subject box")
        return data

    @server.tool(annotations=read_only)
    def suggest_tone(photo_id: int, recipe: dict | None = None, style: str = "subject") -> dict:
        """Tone values Vireo fits to the photo as framed by ``recipe`` (its
        crop matters, its tone does not), for a recipe's ``adjustments``.
        ``style`` is ``subject`` (meters the animal), ``balanced`` or
        ``gentle``. The notes say what was metered."""
        check_recipe(recipe or {})
        return client.get_json(f"/api/photos/{photo_id}/auto-tone", {
            "recipe": json.dumps(recipe or {}), "style": style,
        })

    @server.tool(annotations=read_only)
    def view_edit(
        photo_id: int, recipe: dict, size: int = DEFAULT_EDIT_SIZE, whole_frame: bool = False,
        compare_with: int | None = None, alternate_recipe: dict | None = None,
    ) -> list:
        """Render a recipe without saving it. Returns where the pixels came
        from, then the image. ``size`` is the long edge (256 to 2048);
        ``whole_frame`` ignores the recipe's crop. To check sharpening halos
        and noise at 1:1, use a crop as many pixels wide as ``size``.
        With compare_with, returns three labeled views at the same long edge:
        the unedited original, the proposed edit and another photo rendered
        with alternate_recipe (unedited by default). Use for composition and
        tone. Compare focus separately with focus_crop.

        A recipe holds ``crop`` (``x``, ``y``, ``w``, ``h``) and
        ``adjustments`` such as exposure, highlights, shadows, whites, blacks,
        contrast, texture, clarity, sharpen, sharpen_radius and
        noise_reduction. For noisy RAWs, compare denoise_mode="camera"
        with noise_reduction above zero against an untreated crop. Inspect
        fine texture and the mask boundary at native resolution."""
        check_recipe(recipe)
        if alternate_recipe is not None:
            if compare_with is None:
                raise VireoError("alternate_recipe requires compare_with")
            check_recipe(alternate_recipe)

        def render(pid, settings, role=None):
            headers, body = client.get_with_headers(f"/photos/{pid}/edit-preview", {
                "recipe": json.dumps(settings),
                "size": max(MIN_EDIT_SIZE, min(size, MAX_EDIT_SIZE)),
                "apply_crop": None if whole_frame else "1",
            })
            facts = {"photo_id": pid, "pixels_from": headers.get("X-Vireo-Preview-Origin")}
            if role:
                facts["view"] = role
            return [facts, Image(data=body, format="jpeg")]

        if compare_with is None:
            return render(photo_id, recipe)
        if whole_frame or compare_with == photo_id:
            raise VireoError("Compare the cropped edit with a different photo, without whole_frame")
        return (render(photo_id, {}, "original") + render(photo_id, recipe, "proposed")
                + render(compare_with, alternate_recipe or {}, "alternative"))


def _register_save_tools(server, client):
    """Saving an edit, each one Undo step."""
    writes = mcp_types.ToolAnnotations(read_only_hint=False, destructive_hint=False)

    @server.tool(annotations=writes)
    def save_edit(
        photo_id: int, recipe: dict, reason: str, source: str | None = None,
        replaces: dict | None = None,
    ) -> dict:
        """Save ``recipe`` as the photo's edit. Refused when the photo already
        has one, because that edit is the user's: use save_edit_copy instead.
        To revise an edit you saved yourself, pass the recipe that save
        returned as ``replaces``; it is refused if the edit changed since.
        ``reason`` says what the edit is for and ``source`` who made it; both
        show in Vireo's history. Vireo queues the edit for its XMP sidecar
        like any other."""
        if not recipe:
            raise VireoError("recipe is empty; save_edit does not clear edits")
        check_recipe(recipe)
        if not isinstance(reason, str) or not reason.strip():
            raise VireoError("reason must say what the edit is for")
        current = client.get_json(f"/api/photos/{photo_id}/edit-recipe").get("recipe")
        if current is not None and replaces is None:
            raise VireoError(
                f"Photo {photo_id} already has an edit. Export it as it is, or keep yours "
                "beside it with save_edit_copy."
            )
        if replaces is not None and current != replaces:
            raise VireoError(f"Photo {photo_id}'s edit is not the one in replaces. Read it with get_edit.")
        body = {"recipe": recipe, "expected_recipe": replaces, "description": "Saved photo edit",
                "reason": reason}
        if source:
            body["source"] = source
        data = client.put_json(f"/api/photos/{photo_id}/edit-recipe", body)
        return {"photo_id": photo_id, "recipe": data.get("recipe")}

    @server.tool(annotations=writes)
    def save_edit_copy(photo_id: int, name: str, recipe: dict) -> dict:
        """Save ``recipe`` as a named virtual copy, leaving the photo's own
        edit unchanged. Export it alone with preview_export's
        ``version_id``."""
        if not recipe:
            raise VireoError("recipe is empty")
        check_recipe(recipe)
        data = client.post_json(f"/api/photos/{photo_id}/versions", {
            "name": name, "recipe": recipe, "require_edit": True,
        })
        version = data.get("version") or {}
        return {"photo_id": photo_id, "version_id": version.get("id"), "name": version.get("name"),
                "recipe": data.get("recipe")}


def _export_body(client, photo_ids, preset, destination, subfolder, include_location, max_size, version_id):
    """The export request for these choices over the preset's settings."""
    presets = {p["name"]: p["settings"] for p in client.get_json("/api/export/presets")["presets"]}
    if preset is not None and preset not in presets:
        raise VireoError(f"no export preset named {preset!r}; saved presets: {sorted(presets)}")
    body = dict(presets[preset], preset_name=preset) if preset is not None else {}
    fields = list(body.get("metadata_fields") or [])
    if include_location is True and "location" not in fields:
        fields.append("location")
    elif include_location is False:
        fields = [field for field in fields if field != "location"]
    body["metadata_fields"] = fields
    if destination is not None:
        body["destination"] = os.path.expanduser(destination)
    if subfolder is not None:
        body.update(export_to_subfolder=True, subfolder_name=subfolder)
    if max_size is not None:
        body["max_size"] = max_size
    body.update(photo_ids=list(dict.fromkeys(photo_ids)), list_files=True)
    if version_id is not None:
        quoted = urllib.parse.quote(version_id, safe="")
        version = client.get_json(f"/api/photos/{photo_ids[0]}/versions/{quoted}")["version"]
        body.update(version_id=version_id, version_revision=version["revision"])
    return body


def _preflight_export(client, body):
    """The app's preflight for ``body`` and a fingerprint of all it depends on."""
    data = client.post_json("/api/jobs/export/preflight", body)
    if "files" not in data:
        raise VireoError(OUTDATED_APP_MESSAGE.format(what="list an export's files"))
    library = client.get_json("/api/catalog", {"include_folders": "0"}).get("id")
    state = json.dumps([library, body, data], sort_keys=True)
    return data, hashlib.sha256(state.encode()).hexdigest()


def _export_preview(body, data, token):
    files = data["files"]
    return {
        "token": token,
        "destination": body.get("destination") or "beside each original",
        "destination_folders": data.get("destination_folders"),
        "settings": _pick(body, ("format", "quality", "max_size", "naming_template",
                                 "export_to_subfolder", "subfolder_name", "reveal_after_export")),
        "metadata": data["metadata"],
        "file_count": len(files),
        "edited_count": sum(1 for f in files if f["edited"]),
        "with_coordinates": sum(1 for f in files if f["has_coordinates"]),
        "without_coordinates": [f["photo_id"] for f in files if not f["has_coordinates"]],
        # An app from before this field was added says nothing about it.
        "approximate_coordinates": [f["photo_id"] for f in files if f.get("approximate_coordinates")],
        "skipped": data["skipped"],
        "renamed": data["renames"],
        "files": [_pick(f, ("photo_id", "path", "edited")) for f in files],
    }


def _register_export_tools(server, client):
    """Exporting files, previewed first, and following the job."""
    pending: dict[str, tuple[dict, str]] = {}

    @server.tool(annotations=mcp_types.ToolAnnotations(read_only_hint=True))
    def list_export_presets() -> dict:
        """The user's saved export presets and their settings. An empty
        ``destination`` means beside each original."""
        return _pick(client.get_json("/api/export/presets"), ("presets",))

    @server.tool(annotations=mcp_types.ToolAnnotations(read_only_hint=True))
    def preview_export(
        photo_ids: list[int], preset: str | None = None, destination: str | None = None,
        subfolder: str | None = None, include_location: bool | None = None, max_size: int | None = None,
        version_id: str | None = None,
    ) -> dict:
        """What an export would write, and the ``token`` start_export needs.
        Nothing is written.

        ``preset`` starts from a saved preset's settings; presets are not
        applied otherwise. ``destination`` is an absolute folder (``~`` works)
        and overrides the preset's; ``subfolder`` adds one folder inside it.
        Omit ``include_location`` to keep the preset's metadata selection
        (no location without a preset). True or false explicitly overrides
        only GPS. Check ``metadata.requested_fields`` for the effective choice.
        ``without_coordinates`` lists photos that have none to include.
        ``approximate_coordinates`` lists photos whose position is their named
        place's map point. The files mark those as manual positions.
        ``max_size`` limits the long edge in pixels. ``version_id`` exports a
        virtual copy and takes exactly one photo.

        Existing files are never overwritten: ``renamed`` lists the names that
        would change instead. ``skipped`` lists photos that would not be
        written, and why. At most 500 photos."""
        if not photo_ids:
            raise VireoError("give at least one photo id")
        if version_id is not None and len(photo_ids) != 1:
            raise VireoError("version_id exports one photo at a time")
        body = _export_body(client, photo_ids, preset, destination, subfolder,
                            include_location, max_size, version_id)
        data, fingerprint = _preflight_export(client, body)
        if not data["files"]:
            raise VireoError(f"No photo would be written: {data['skipped']}")
        token = secrets.token_urlsafe(16)
        pending[token] = (body, fingerprint)
        while len(pending) > MAX_PENDING_PREVIEWS:
            del pending[next(iter(pending))]
        return _export_preview(body, data, token)

    @server.tool(annotations=mcp_types.ToolAnnotations(read_only_hint=False, destructive_hint=False))
    def start_export(token: str) -> dict:
        """Run exactly the export a preview_export described. Refused when
        anything it depends on changed since (an edit, the metadata it would
        write, the source file, the library, a file in the way); preview
        again then. A change while the job is starting fails the job with
        nothing written. During the run, a photo whose source changes or
        whose file name is taken fails and is not written. Photos the preview skipped are left out. A token
        works once.
        Returns the ``job_id`` to follow with get_job."""
        if token not in pending:
            raise VireoError("That token is unknown or already used. Call preview_export again.")
        body, fingerprint = pending.pop(token)
        data, current = _preflight_export(client, body)
        if current != fingerprint:
            raise VireoError("The export would differ from the preview now. Call preview_export again.")
        # The worker checks these against what it loaded and where it would
        # write, so a change after this point writes nothing either.
        expected = {str(f["photo_id"]): _pick(f, ("path", "content_key")) for f in data["files"]}
        started = client.post_json("/api/jobs/export", {
            **body, "photo_ids": [f["photo_id"] for f in data["files"]], "expected_content": expected,
        })
        return {"job_id": started.get("job_id"), "photo_count": len(expected)}

    @server.tool(annotations=mcp_types.ToolAnnotations(read_only_hint=True))
    def get_job(job_id: str, wait_seconds: int = 0) -> dict:
        """A background job's status, progress, errors and result.
        ``wait_seconds`` (up to 50) waits that long for it to finish; call
        again while ``status`` is not completed, failed or cancelled. A failed
        job can still have done part of its work: read ``result``."""
        path = f"/api/jobs/{urllib.parse.quote(job_id, safe='')}"
        deadline = time.monotonic() + max(0, min(wait_seconds, MAX_JOB_WAIT))
        job = client.get_json(path)
        while job.get("status") not in TERMINAL_JOB_STATUSES and time.monotonic() < deadline:
            time.sleep(JOB_POLL_SECONDS)
            job = client.get_json(path)
        return job_summary(job)


#: Request fields that leave a stage out of a Process run.
_STAGE_SKIPS = {
    "classify": {"skip_classify": True},
    "masks": {"skip_extract_masks": True},
    "eye_keypoints": {"skip_eye_keypoints": True},
    "group": {"skip_regroup": True, "review_mode": None},
    "misses": {"miss_enabled": False},
}
_PROCESS_FLAGS = ("skip_classify", "skip_extract_masks", "skip_eye_keypoints", "skip_regroup",
                  "miss_enabled", "review_mode")
_PROCESS_JOB_TYPES = ("pipeline", "classify", "extract-masks", "import-photos", "import", "import-in-place", "import-parts", "scan")


def _process_stages(process):
    """Which stages a saved process runs, by the names ``skip`` takes."""
    return {
        "classify": not process["skip_classify"],
        "masks": not process["skip_extract_masks"],
        "eye_keypoints": not (process["skip_eye_keypoints"] or process["skip_extract_masks"]),
        "group": not process["skip_regroup"] or process["review_mode"] == "species",
        "misses": process["miss_enabled"] and not (process["skip_regroup"] or process["skip_classify"]),
    }


def _process_body(client, scope, process_id, skip, reclassify, model_ids):
    """The Process request for these choices. It spells out every stage flag and
    does not name the saved process, so editing or deleting that process later
    cannot change or block the run."""
    given = {key: value for key, value in scope.items() if value is not None}
    if len(given) != 1:
        raise VireoError("give exactly one of photo_ids, folder_id and collection_id")
    unknown = sorted(set(skip or ()) - set(_STAGE_SKIPS))
    if unknown:
        raise VireoError(f"no stage named {unknown}; skip takes {sorted(_STAGE_SKIPS)}")
    processes = {p["id"]: p for p in client.get_json("/api/processes")}
    if process_id not in processes:
        saved = {pid: p["name"] for pid, p in processes.items()}
        raise VireoError(f"no saved process {process_id}; saved processes: {saved}")
    if "folder_id" in given:
        given = {"folder_ids": [given["folder_id"]]}
    elif "photo_ids" in given:
        given = {"photo_ids": list(dict.fromkeys(given["photo_ids"]))}
    body = {**given, **_pick(processes[process_id], _PROCESS_FLAGS),
            "reclassify": reclassify}
    for stage in skip or ():
        body.update(_STAGE_SKIPS[stage])
    # A saved process with the eye stage opts into eye detection, as the app
    # does when it expands one itself.
    body["eye_detect_override"] = not body["skip_eye_keypoints"]
    if selected := model_ids or processes[process_id].get("model_ids"):
        body["model_ids"] = list(selected)
    return body


def _plan_process(client, body):
    plan = client.post_json("/api/pipeline/plan", {**body, "describe_run": True})
    if "run" not in plan:
        raise VireoError(OUTDATED_APP_MESSAGE.format(what="describe a Process run"))
    return plan


def _unfinished_jobs(client):
    jobs = client.get_json("/api/jobs")["active"]
    return [
        {**_pick(job, ("id", "type", "status", "workspace_id")),
         "catalog_id": job.get("workspace_id"),
         "scope": (job.get("config") or {}).get("collection_name")}
        for job in jobs
        if job.get("type") in _PROCESS_JOB_TYPES and job.get("status") not in TERMINAL_JOB_STATUSES
    ]


def _process_preview(client, body, plan, token):
    run = plan["run"]
    replaces = []
    if plan["stages"].get("Group", {}).get("state") == "will-run":
        # Said even when there are none yet: another run can write them first.
        replaces.append("the library's latest review results, if it has any by then")
    if body["reclassify"] and run["models"]:
        replaces.append(
            "the photos' detected boxes and these models' predictions, with up to "
            f"{run['replaced_reviews']['predictions']} accepted or rejected predictions on "
            f"{run['replaced_reviews']['photos']} photos (saved species keywords stay)"
        )
    return {
        "token": token,
        "verification": plan.get("verification"),
        "repair_scope": plan.get("repair_scope"),
        "photo_count": run["photo_count"],
        "missing_folder_note": (plan.get("scope") or {}).get("missing_folder_note"),
        "stages": {name: _pick(stage, ("state", "summary")) for name, stage in plan["stages"].items()},
        "marks_misses": run["misses"],
        "models": run["models"],
        "species_lists": [os.path.basename(path) for path in run["labels_files"]],
        "settings": {key: value for key, value in run["settings"].items() if key != "digest"},
        "replaces": replaces,
        "unfinished_jobs": _unfinished_jobs(client),
    }


def _register_process_tools(server, client):
    """Process runs, previewed first, and stopping one."""
    pending: dict[str, tuple[dict, dict]] = {}

    @server.tool(annotations=mcp_types.ToolAnnotations(read_only_hint=True))
    def list_processes() -> dict:
        """The user's saved processes and the stages each runs, and the
        library's default (null when none is set)."""
        default = client.get_json("/api/pipeline/config").get("default_process_id")
        return {
            "default_process_id": default,
            "processes": [{"id": p["id"], "name": p["name"], "stages": _process_stages(p), **_pick(p, ("model_ids",))}
                          for p in client.get_json("/api/processes")],
        }

    @server.tool(annotations=mcp_types.ToolAnnotations(read_only_hint=True))
    def preview_process(
        process_id: int, photo_ids: list[int] | None = None, folder_id: int | None = None,
        collection_id: int | None = None, skip: list[str] | None = None, reclassify: bool = False,
        model_ids: list[str] | None = None,
        repair_frames: dict[str, str] | None = None, include_reviewed: bool = False,
    ) -> dict:
        """What a Process run would do, and the ``token`` start_process needs.
        Nothing runs.

        Give one scope: ``photo_ids``, ``folder_id`` (with its subfolders) or
        ``collection_id``. ``process_id`` comes from list_processes. ``skip``
        leaves out stages it would run: classify, masks, eye_keypoints, group,
        misses. The run covers exactly the photos in scope now, except those
        ``missing_folder_note`` names: photos whose folder is marked missing are
        skipped until a folder check finds it again (null when there are none).

        ``replaces`` lists what the run overwrites. Grouping replaces the
        library's latest review results, even for a few photos. ``reclassify``
        detects and classifies again instead of reusing earlier results; use it
        when the user asks, or when a run reports boxes that need it.
        ``unfinished_jobs`` lists imports and runs already under way with their
        ``catalog_id``. Avoid starting a second run over the same photos.

        For automatic_frame_failure only, pass repair_frames mapping each failed
        photo ID to the reported source_generation. Use those photo_ids and
        reclassify=true. This skips grouping and omits reviewed photos by default.
        Only set include_reviewed after an explicit choice for this batch."""
        scope = {"photo_ids": photo_ids or None, "folder_id": folder_id, "collection_id": collection_id}
        body = _process_body(client, scope, process_id, skip, reclassify, model_ids)
        if repair_frames is not None:
            body.update(repair_frames=repair_frames, include_reviewed=include_reviewed,
                        skip_regroup=True, review_mode=None, miss_enabled=False)
        plan = _plan_process(client, body)
        if repair_frames is not None:
            if "repair_scope" not in plan or "repair" not in plan["run"]:
                raise VireoError("This Vireo version cannot guard a frame repair")
            body["photo_ids"] = plan["repair_scope"]["photo_ids"]
            body["repair_frames"] = plan["run"]["repair"]["frames"]
            if not body["photo_ids"]:
                return {"token": None, "photo_count": 0, "repair_scope": plan["repair_scope"]}
        if not plan["run"]["photo_count"]:
            raise VireoError("There are no photos in that scope.")
        # Pinned, so a model or species list chosen later cannot change the run.
        if plan["run"]["models"]:
            body["model_ids"] = [model["id"] for model in plan["run"]["models"]]
        if plan["run"]["labels_files"]:
            body["labels_files"] = plan["run"]["labels_files"]
        token = secrets.token_urlsafe(16)
        pending[token] = (body, plan["run"])
        while len(pending) > MAX_PENDING_PREVIEWS:
            del pending[next(iter(pending))]
        return _process_preview(client, body, plan, token)

    @server.tool(annotations=mcp_types.ToolAnnotations(read_only_hint=False, destructive_hint=True))
    def start_process(token: str) -> dict:
        """Run exactly the Process run a preview_process described, when the
        user asked for it. Refused when the library, the photos in scope, the
        models, the species lists, the settings or the reviewed predictions it
        would replace changed since; preview again then. A run that changes
        while it waits behind another fails without running. A review made
        after a re-classify begins, on a photo it has not reached, is replaced
        like the others. A token works once.
        Returns the ``job_id`` to follow with get_job."""
        if token not in pending:
            raise VireoError("That token is unknown or already used. Call preview_process again.")
        body, described = pending.pop(token)
        # The app compares its own description with this one as it fixes the
        # run's photos, and again when the run leaves the queue.
        started = client.post_json("/api/jobs/pipeline", {**body, "expected_run": described})
        return {"photo_count": described["photo_count"], **_pick(started, ("job_id", "model_warning"))}

    @server.tool(annotations=mcp_types.ToolAnnotations(read_only_hint=False, destructive_hint=False))
    def cancel_process(job_id: str) -> dict:
        """Stop a Process run. Results it already saved stay, and a later run
        continues from them."""
        quoted = urllib.parse.quote(job_id, safe="")
        job = client.get_json(f"/api/jobs/{quoted}")
        if job.get("type") != "pipeline":
            raise VireoError(f"{job_id} is not a Process run (it is {job.get('type')}); stop it in Vireo.")
        client.post_json(f"/api/jobs/{quoted}/cancel")
        return {"job_id": job_id, "cancel_requested": True}


def _register_write_tools(server, client):
    """The catalog writes; each is one Undo step in Vireo."""

    @server.tool()
    def set_flag(
        photo_ids: list[int], flag: str,
        source: str | None = None, reason: str | None = None,
    ) -> dict:
        """Flag photos: ``flagged`` (a pick), ``rejected`` or ``none``.

        Optional ``source`` names who decided (up to 60 characters), and
        ``reason`` explains why (up to 300). The app validates and records
        them in the undoable edit and the current photo's ``flag_note``.

        A pick leads its species across the whole library when no highlight
        does, ahead of better photos nobody flagged. ``leader_changes`` lists
        the species whose leading photo these picks replaced: compare
        ``before`` with ``now`` at 1:1, and call choose_best_photo with the
        better one if it is ``before``.
        """
        body: dict[str, object] = {"photo_ids": photo_ids, "flag": flag}
        if flag == "flagged":
            body["report_leader_changes"] = True
        if source is not None:
            body["source"] = source
        if reason is not None:
            body["reason"] = reason
        data = client.post_json("/api/batch/flag", body)
        return {"updated": data.get("updated"), "flag": flag, **_pick(data, ("leader_changes",))}

    @server.tool()
    def set_rating(photo_ids: list[int], rating: int) -> dict:
        """Set the star rating (0 to 5) on photos."""
        data = client.post_json("/api/batch/rating", {"photo_ids": photo_ids, "rating": rating})
        return {"updated": data.get("updated"), "rating": rating}

    @server.tool()
    def add_keyword(
        photo_ids: list[int], name: str | None = None, keyword_id: int | None = None
    ) -> dict:
        """Tag photos with a keyword by ``keyword_id`` (from search_keywords)
        or by ``name``, which creates the keyword if it does not exist."""
        body: dict[str, object] = {"photo_ids": photo_ids}
        if keyword_id is not None:
            body["keyword_id"] = keyword_id
        elif name:
            body["name"] = name
        else:
            raise VireoError("give a keyword name or keyword_id")
        data = client.post_json("/api/batch/keyword", body)
        return {"updated": data.get("updated"), "keyword_id": data.get("keyword_id")}

    @server.tool()
    def remove_keyword(photo_ids: list[int], keyword_id: int) -> dict:
        """Remove a keyword from photos."""
        return client.post_json(
            "/api/batch/keyword-remove", {"photo_ids": photo_ids, "keyword_id": keyword_id}
        )


# -- connection info for clients -----------------------------------------------

def server_command():
    """The argv that starts this MCP server for this install.

    A PyInstaller build is the sidecar binary itself; a checkout runs
    ``app.py`` with the interpreter in use.
    """
    if getattr(sys, "frozen", False):
        return [sys.executable, "--mcp"]
    app_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "app.py")
    return [sys.executable, app_path, "--mcp"]


def _shell_command(command):
    """Copyable argv for POSIX shells or Windows PowerShell."""
    if sys.platform == "win32":
        return "& " + " ".join("'" + arg.replace("'", "''") + "'" for arg in command)
    return shlex.join(command)


def connect_info():
    """Client setup for this install; existing Claude fields stay available."""
    command = server_command()
    return {
        "command": command,
        "shell": "PowerShell" if sys.platform == "win32" else "a terminal",
        "claude_code": _shell_command(["claude", "mcp", "add", SERVER_NAME, "--", *command]),
        "claude_desktop": {
            "mcpServers": {SERVER_NAME: {"command": command[0], "args": command[1:]}}
        },
        "codex": {
            "command": _shell_command(["codex", "mcp", "add", SERVER_NAME, "--", *command]),
            "config_toml": (
                f"[mcp_servers.{SERVER_NAME}]\n"
                f"command = {json.dumps(command[0], ensure_ascii=False)}\n"
                f"args = {json.dumps(command[1:], ensure_ascii=False)}\n"
            ),
        },
    }


def main():
    """Serve MCP over stdio until the client closes the pipe."""
    build_server(VireoClient()).run(transport="stdio")


if __name__ == "__main__":
    main()
