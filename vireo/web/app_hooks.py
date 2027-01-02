"""App-wide request hooks and the per-request ``Database``.

``register_app_hooks`` installs the app-wide hooks listed below.
``start_after_first_request`` separately registers deferred maintenance.

* ``before_request``, in this order: request timing and id
  (``_start_timer``), the browser-surface guard
  (``_protect_browser_surface``), the ``/api/v1`` token check
  (``_enforce_api_v1_token``), the non-object JSON body check
  (``_reject_non_object_json_body``), the long-request watch
  (``_watch_request``), and the library mutation
  reservation (``_reserve_workspace_mutation``). Flask runs them in
  registration order and stops at the first that returns a response, so the
  order is part of the security contract: a cross-site or malformed request
  is refused before it can take a reservation.
* ``after_request``: action/slow/API logging plus the security headers and
  browser session cookie (``_log_requests``); the
  ``X-Vireo-Config-Recovery`` header on every successful response when the
  previous read fell back to defaults (``_include_config_recovery_notice``),
  so a user who edits settings via any blueprint still learns their
  configuration was replaced; and, when automatic species photo review is
  on, scheduling that review for photos whose species tags this successful
  request committed (``_review_confirmed_species``). Scheduling never fails
  the response.
* ``errorhandler(Exception)``: ``_handle_error``, which answers a search
  interrupted by ``claim_search_lane`` with a quiet 409, and a read whose
  client disconnected with a quiet 499.
* ``teardown_appcontext``: ``close_request_db`` closes the per-request
  ``Database`` that ``get_request_db`` opened on ``g``.
* ``teardown_request``: ``_release_workspace_mutation`` and
  ``_unwatch_request``.
"""

from __future__ import annotations

import contextlib
import json
import logging
import re
import secrets
import sqlite3
import threading
import time
import uuid
from collections.abc import Callable, Collection
from typing import TYPE_CHECKING
from urllib.parse import parse_qs, urlsplit

from config import config_recovery_notice
from db import Database
from flask import abort, g, has_request_context, jsonify, request
from jobs import WorkspaceBusyError
from repositories.predictions import DeferredIdentificationError
from services import search_lanes
from web.client_connection import client_gone_check
from web.request_watch import REQUEST_WATCH, describe_shape
from web.responses import json_error
from werkzeug.exceptions import HTTPException

if TYPE_CHECKING:
    from flask import Flask, Response
    from services.service_types import ErrorResponse
    from web.web_types import AppConfig, GetDb, GetRunner

log = logging.getLogger(__name__)

# Reads that use POST only because their body (a rule tree or an id list) is
# too big for a query string. Browse issues them on every folder or filter
# change, so reserving for them blocked browsing for the length of a NAS send.
# They also stop when their client disconnects. Only add a route here if it
# writes nothing.
READ_ONLY_POST_ENDPOINTS = frozenset({
    "photos.api_photos_query", "photos.api_photos_companion_count",
    "review_snapshots.review_photos",
    "photos.api_photos_by_ids", "photos.api_photos_geo",
    "photos.api_selected_analysis_readiness",
    "library.resolve_view", "library.navigate", "library.inspect_selection",
    "browse.api_browse_photo_counts", "browse.api_species_navigation",
    "browse.api_selection_keyword_suggestions",
    "browse.api_selection_prediction_suggestions",
    "browse.api_selection_wildlife_state",
    "photo_edit_recipes.api_photo_edit_recipe_summary",
    "collections.api_collection_preview",
    "life_list.api_life_list", "life_list.api_life_list_species",
    "life_list.api_life_list_export",
    "export.api_job_export_site_preflight", "export.api_job_publish_site_preflight",
    "google_photos.preview",
    "inat.api_inat_possible_duplicates",
    "pipeline.api_pipeline_plan",
    "edit_suggestions.api_edit_suggestions_status",
})
_STOPS_WITHOUT_CLIENT = READ_ONLY_POST_ENDPOINTS | {
    f"v1_{endpoint.rpartition('.')[2]}" for endpoint in READ_ONLY_POST_ENDPOINTS
}

# Sending and source cleanup establish their own exclusive reservations.
# Control requests remain available while a transfer holds the library.
# ``create_app`` copies this into the mutable set it hands to
# ``register_app_hooks``; its /api/v1 alias loop then adds ``v1_<view>`` for
# every aliased endpoint listed here, so headless clients get the same
# exemptions.
RESERVATION_EXEMPT_ENDPOINTS = frozenset({
    "imports.api_send_pending_archive",
    "system.api_shutdown", "system.api_v1_shutdown",
    "jobs.api_job_cancel", "jobs.api_job_pause", "jobs.api_job_resume",
    "jobs.api_jobs_cancel_queued", "jobs.api_jobs_control", "jobs.api_change_queue",
    # The list of jobs to start again after an update restart.
    "update_resume.save", "update_resume.clear", "update_resume.acknowledge",
    "move_cleanup.source_cleanup", "media.api_cancel_edit_preview",
}) | READ_ONLY_POST_ENDPOINTS | frozenset({
    # Explicit diagnostic action, but its MCP tool calls only read the catalog.
    "system.api_system_mcp_check", "system.preview_troubleshooting",
}) | frozenset({
    # Writes Claude Desktop's own settings file, never the catalog, so a
    # NAS send has nothing to protect from it.
    "system.api_claude_desktop_change",
})

# These requests still reserve their workspace against a new transfer or
# deletion. A running transfer can admit them subject to the checks below.
TRANSFER_SCOPED_ENDPOINTS = frozenset({
    # The runner checks the import's folder trees at job registration.
    "imports.api_job_import_photos",
    "imports.api_job_import_in_place",
    "imports.api_job_import_in_place_restart",
    # Review writes update the catalog and pending XMP queue atomically.
    # History checks the actual action under its writer lock before replay.
    "photo_review.set_flag", "photo_review.set_flags", "v1_set_flag", "v1_set_flags",
    "photo_review.set_rating", "photo_review.set_ratings",
    # Best-photo choices and highlights are catalog rows about a photo's id,
    # which a transfer keeps.
    "species_best.api_species_best_choose", "v1_api_species_best_choose",
    "highlights.api_species_highlights_add", "highlights.api_species_highlights_remove",
    "highlights.api_species_highlights_order", "library.change_highlights",
    "highlights.api_photo_preferences_set", "highlights.api_photo_preferences_clear",
    "history.api_undo", "history.api_redo",
    # Pins the photos for a rating or flag; refuses other actions itself.
    "library.preview_targets",
})


def _read_only_burst_evidence_request() -> bool:
    """Only evidence reads may skip reservation; analysis keeps the normal guard."""
    if request.method != "POST" or request.endpoint not in {
        "photos.api_selected_photos_burst_evidence", "v1_api_selected_photos_burst_evidence",
    }:
        return False
    body = request.get_json(silent=True)
    # Match the route's boolean contract exactly. Invalid values must never
    # become a new way around the library guard.
    return isinstance(body, dict) and ("analyze" not in body or body["analyze"] is False)


def _mutation_label() -> str:
    """Name the edit a library reservation would block."""
    if request.endpoint in {"photo_review.set_flag", "v1_set_flag"}:
        return f"the flag edit for photo {(request.view_args or {}).get('photo_id')}"
    if request.endpoint in {"photo_review.set_flags", "v1_set_flags"}:
        return "the batch flag edit"
    return f"the request {request.method} {request.path}"


def start_after_first_request(app: Flask, kickoff: Callable[[], object]) -> None:
    """Launch maintenance once requests can run, never during construction."""
    lock = threading.Lock()
    started = False

    @app.after_request
    def launch(response: Response) -> Response:
        nonlocal started
        with lock:
            if started:
                return response
            started = True
        try:
            kickoff()
        except RuntimeError:
            # Shutdown may win after the request started. Maintenance must
            # not turn that response into an error or restart stopped workers.
            log.warning("Could not start deferred startup maintenance", exc_info=True)
        return response


def _review_media() -> bool:
    return request.method == "GET" and bool(re.fullmatch(
        r"/(?:thumbnails/[0-9]+\.jpg|photos/[0-9]+/(?:preview|crop|focus-crop)|api/masks/[0-9]+/[^/]+\.png)",
        request.path,
    ))


def _review_token() -> str | None:
    if not has_request_context() or not (request.path.startswith("/api/") or _review_media()):
        return None
    token = request.headers.get("X-Vireo-Review")
    # Browser image elements cannot add custom headers. Only inherit a run
    # from an explicit review page on this same origin for media requests.
    if not token and request.headers.get("Sec-Fetch-Dest") == "image" and request.referrer:
        ref = urlsplit(request.referrer)
        if ref.netloc == request.host and ref.path in (
            "/cull", "/review", "/browse", "/locations/review", "/audit", "/map", "/id-conflicts", "/id-conflicts/review", "/misses",
        ):
            token = parse_qs(ref.query).get("library_review", [None])[0]
    return token


def get_request_db(db_path: str) -> Database:
    """Get a Database instance. One connection per request via Flask g."""
    if "db" not in g:
        g.db = Database(
            db_path,
            initialize_schema=(db_path == ":memory:"),
        )
        token = _review_token()
        if token:
            with g.db.transaction():
                owner = g.db.library.bind_review(token)
            if owner is None:
                abort(409, "Review unavailable. Reopen the view in Browse.")
            g.db.verify_catalog_key(owner)
            # Jobs open their own connection; they must re-project the targets.
            g.library_review = owner
        elif has_request_context() and "import_review" in request.args and _review_media():
            review = request.args.get("import_review", type=int)
            if (not review or not 0 < review < 2**63 or not g.db.catalog_key
                    or not g.db.library.bind_import_review(g.db.catalog_key, review)):
                abort(404)
        if has_request_context() and request.endpoint in _STOPS_WITHOUT_CLIENT:
            _stop_without_client(g.db)
    return g.db


def close_request_db(exc: BaseException | None) -> None:
    """Close the request's Database, if one was opened."""
    db = g.pop("db", None)
    if db is not None:
        db.close()


def _stop_without_client(db: Database) -> None:
    """Interrupt this request's reads once its client has disconnected.

    Only for requests that write nothing: a write must finish even when the
    page that asked for it is gone.
    """
    if "client_gone" not in g:
        g.client_gone = client_gone_check(request.environ)
    checks = [check for check in (g.get("search_superseded"), g.client_gone) if check]
    if checks:
        search_lanes.cancel_when(db, *checks)


def hold_requested() -> bool:
    """Only user launches from an opted-in client enter the queue on hold."""
    return (has_request_context() and request.method == "POST"
            and request.headers.get("X-Vireo-Queue") == "hold" and not g.get("automatic_job"))


def claim_search_lane(db: Database) -> None:
    """Let a newer request on this request's search lane cancel it.

    Read routes the page re-issues on every search change call this with
    their ``Database``. The read also stops when its client disconnects,
    with or without the lane headers.
    """
    parsed = search_lanes.parse_lane(
        request.headers.get(search_lanes.LANE_HEADER),
        request.headers.get(search_lanes.SEQ_HEADER),
    )
    if parsed is not None:
        g.search_superseded = search_lanes.SEARCH_LANES.claim(*parsed)
    _stop_without_client(db)


def check_search_lane() -> None:
    """Stop an abandoned read between filesystem reads as well as during SQL."""
    for abandoned in (g.get("search_superseded"), g.get("client_gone")):
        if abandoned and abandoned():
            raise sqlite3.OperationalError("interrupted")


def _start_timer() -> None:
    g.request_start_time = time.time()
    supplied_request_id = request.headers.get("X-Request-ID", "")
    if re.fullmatch(r"[A-Za-z0-9._-]{1,64}", supplied_request_id):
        g.request_id = supplied_request_id
    else:
        g.request_id = uuid.uuid4().hex


def _browser_surface_refusal(config: AppConfig) -> ErrorResponse | None:
    """The refusal for a request on the browser surface, or ``None``.

    The check behind ``_protect_browser_surface`` (see there), reading
    ``app.config`` as ``config``.
    """
    if not config["BROWSER_AUTH_ENABLED"]:
        return None

    path = request.path
    if path.startswith("/api/v1/") or path in {
        "/api/health",
        "/api/shutdown",
    }:
        return None

    protected = (
        path.startswith("/api/")
        or path.startswith("/photos/")
        or path.startswith("/thumbnails/")
        or path.startswith("/masks/")
    )
    if not protected:
        return None

    # Native desktop clients cannot use the HttpOnly browser cookie.
    # They authenticate with the same per-runtime secret as /api/v1.
    expected_api_token = config.get("API_TOKEN")
    supplied_api_token = request.headers.get("X-Vireo-Token", "")
    if (
        expected_api_token
        and supplied_api_token
        and secrets.compare_digest(
            supplied_api_token.encode("utf-8"),
            expected_api_token.encode("utf-8"),
        )
    ):
        return None

    fetch_site = request.headers.get("Sec-Fetch-Site", "").lower()
    if fetch_site and fetch_site not in {"same-origin", "none"}:
        return json_error(
            "Non-origin requests are not allowed",
            403,
            code="cross_site_request",
        )

    origin = request.headers.get("Origin")
    if origin:
        parsed = urlsplit(origin)
        expected = urlsplit(request.host_url)
        if (parsed.scheme, parsed.netloc) != (expected.scheme, expected.netloc):
            return json_error(
                "Cross-origin requests are not allowed",
                403,
                code="cross_origin_request",
            )

    cookie_name = config["BROWSER_SESSION_COOKIE"]
    expected_token = config["BROWSER_SESSION_TOKEN"]
    if not secrets.compare_digest(
        request.cookies.get(cookie_name, "").encode("utf-8"),
        expected_token.encode("utf-8"),
    ):
        return json_error(
            "Browser session required",
            401,
            code="browser_session_required",
        )

    if (
        request.method not in {"GET", "HEAD", "OPTIONS"}
        and request.headers.get("X-Vireo-Client") != "browser"
    ):
        return json_error(
            "Missing browser request header",
            403,
            code="browser_header_required",
        )
    return None


def _action_log_detail() -> str:
    """The `` key=value`` suffix the action log adds for a POST/DELETE."""
    # Log user actions with details about what changed
    detail = ""
    path = request.path
    if path in ("/api/capture-time/preview", "/api/jobs/capture-time"):
        body = {}
    else:
        body = request.get_json(silent=True) or {}
        if not isinstance(body, dict):
            # Valid non-object JSON (5, "x", [..]) — the
            # .get() calls below would 500 the response of
            # any endpoint after it already ran.
            body = {}
    if "/rating" in path:
        detail = f" rating={body.get('rating')}"
    elif "/flag" in path:
        detail = f" flag={body.get('flag')}"
    elif "/keywords" in path and request.method == "POST":
        detail = f" keyword={body.get('name')}"
    elif "/accept" in path:
        detail = " (accept prediction)"
    elif "/reject" in path:
        detail = " (reject prediction)"
    elif "batch" in path:
        # The view already ran (and may have committed), so a
        # malformed ``photo_ids`` must not turn its response
        # into a 500 here.
        ids = body.get("photo_ids")
        if isinstance(ids, list):
            detail = f" ({len(ids)} photos)"
    elif "/classify" in path:
        detail = f" collection={body.get('collection_id')}"
    elif "/scan" in path:
        detail = f" root={body.get('root', '')}"
    return detail


def _log_request_timing(response: Response) -> None:
    """Log the action, slow-request and API lines for the finished request."""
    start_time = g.get("request_start_time")
    if start_time is not None:
        elapsed = time.time() - start_time
        if request.method in ("POST", "DELETE"):
            detail = _action_log_detail()
            log.info(
                "Action: %s %s → %s (%.1fs)%s request_id=%s",
                request.method,
                request.path,
                response.status_code,
                elapsed,
                detail,
                getattr(g, "request_id", "-"),
            )
        elif elapsed > 0.5 and not g.get("request_abandoned"):
            # An abandoned read was interrupted on purpose; its elapsed
            # time is how long the page waited before the next keystroke
            # or before it closed, not a real slow request.
            log.warning(
                "Slow request: %s %s took %.1fs request_id=%s",
                request.method,
                request.path,
                elapsed,
                getattr(g, "request_id", "-"),
            )
        if request.path.startswith("/api/"):
            _quiet = request.method == "GET" and request.path == "/api/jobs"
            (log.debug if _quiet else log.info)(
                "API: %s %s → %s (%.3fs) request_id=%s",
                request.method,
                request.path,
                response.status_code,
                elapsed,
                getattr(g, "request_id", "-"),
            )


def _finish_response(response: Response, config: AppConfig) -> Response:
    """Stamp the request id and security headers; set the session cookie."""
    request_id = getattr(g, "request_id", None)
    if request_id:
        response.headers["X-Request-ID"] = request_id
    response.headers["X-Content-Type-Options"] = "nosniff"
    response.headers["X-Frame-Options"] = "DENY"
    response.headers["Referrer-Policy"] = "same-origin"
    response.headers["Content-Security-Policy-Report-Only"] = (
        "default-src 'self'; "
        "script-src 'self' 'unsafe-inline' 'unsafe-eval' https://unpkg.com; "
        "style-src 'self' 'unsafe-inline' https://unpkg.com; "
        "img-src 'self' data: blob: https:; "
        "connect-src 'self' https:; frame-ancestors 'none'; "
        "base-uri 'self'; form-action 'self'"
    )
    if (
        config["BROWSER_AUTH_ENABLED"]
        and response.mimetype == "text/html"
        and 200 <= response.status_code < 400
    ):
        response.set_cookie(
            config["BROWSER_SESSION_COOKIE"],
            config["BROWSER_SESSION_TOKEN"],
            httponly=True,
            samesite="Strict",
            secure=request.is_secure,
            path="/",
        )
    return response


# Catch uncaught exceptions so they don't disappear silently
def _handle_error(e: Exception) -> ErrorResponse | HTTPException:
    if isinstance(e, DeferredIdentificationError):
        return json_error(str(e), 409, code='identification_deferred')
    if isinstance(e, WorkspaceBusyError):
        return json_error(str(e), 409, code="workspace_busy")
    if isinstance(e, HTTPException):
        return e
    if search_lanes.is_interrupt_for(e, g.get("search_superseded")):
        # The page already sent a newer request for this loader and will
        # ignore this response; the interrupt is the point, not a fault.
        log.info("Superseded: %s %s", request.method, request.path)
        g.request_abandoned = True
        return json_error(
            "A newer request replaced this one", 409,
            code=search_lanes.SUPERSEDED_CODE,
        )
    if search_lanes.is_interrupt_for(e, g.get("client_gone")):
        log.info(
            "Stopped %s %s: the page or script that asked for it disconnected request_id=%s",
            request.method, request.path, getattr(g, "request_id", "-"),
        )
        g.request_abandoned = True
        return json_error("The client disconnected", 499, code="client_disconnected")
    log.exception("Unhandled error: %s %s", request.method, request.path)
    return jsonify({
        "error": "Internal server error",
        "code": "internal_error",
        "message": "Something went wrong in Vireo. Try again.",
        "request_id": getattr(g, "request_id", None),
    }), 500


def _reject_non_object_json_body() -> ErrorResponse | None:
    """Refuse a JSON body that parses to anything but an object.

    Every API route reads its body as an object, usually through
    ``request.get_json(silent=True) or {}``. That guards only against a
    missing or unparsable body: a valid non-object document such as
    ``"x"``, ``[1]`` or ``5`` comes through as-is and the route's first
    ``body.get(...)`` raises, so the client gets a 500 instead of a 400.
    Answering here covers every route at once, before the request takes
    a library reservation. Unparsable JSON is left to the route, which
    already decides how to report it.
    """
    if request.method not in {"POST", "PUT", "PATCH", "DELETE"}:
        return None
    if not request.path.startswith("/api/") or not request.is_json:
        return None
    body = request.get_json(silent=True)
    if body is None or isinstance(body, dict):
        return None
    return json_error(
        "request body must be a JSON object", 400,
        code="json_body_not_object",
    )


def _watch_request() -> None:
    """Let ``web.request_watch`` log this request if it is still running much later."""
    if not request.path.startswith("/api/"):
        return
    body = request.get_json(silent=True) if request.is_json else None
    g.request_watch_key = REQUEST_WATCH.begin(
        f"{request.method} {request.path}",
        describe_shape(request.args.to_dict() if body is None else body),
        g.request_id,
    )


def _unwatch_request(exc: BaseException | None) -> None:
    key = g.pop("request_watch_key", None)
    if key is not None:
        REQUEST_WATCH.end(key)


def _release_workspace_mutation(exc: BaseException | None) -> None:
    reservation = g.pop("nas_workspace_mutation", None)
    if reservation is not None:
        reservation.__exit__(None, None, None)


def _include_config_recovery_notice(response: Response) -> Response:
    """Stamp every successful response with the recovery notice, if any.

    Any writer that falls back to defaults (settings, export, …) sets the
    in-memory notice, so every blueprint's responses must carry it — a
    settings-only hook would hide the recovery from a user whose next
    request happens to land in another blueprint.
    """
    if 200 <= response.status_code < 300:
        notice = config_recovery_notice()
        if notice:
            response.headers["X-Vireo-Config-Recovery"] = json.dumps(notice)
    return response


def register_app_hooks(
    app: Flask, *, get_db: GetDb, get_runner: GetRunner, reservation_exempt_endpoints: Collection[str],
) -> None:
    """Install the app-wide request hooks on ``app``.

    ``get_db`` returns the request's ``Database`` and ``get_runner`` the
    app's ``JobRunner``.
    ``reservation_exempt_endpoints`` is the set of endpoint names that skip
    the library mutation reservation; it is read at request time, so
    endpoints ``create_app`` adds after this call are honored.
    """

    # Request timing middleware — logs slow requests and user actions
    app.before_request(_start_timer)

    @app.before_request
    def _protect_browser_surface() -> ErrorResponse | None:
        """Keep hostile web pages away from Vireo's localhost interface.

        `/api/v1` remains token-authenticated for automation.  The internal
        browser API and photo responses use an HttpOnly, SameSite-strict
        session established by a Vireo HTML page.  Unsafe browser requests
        additionally carry a header that cross-origin forms cannot emit.
        """
        return _browser_surface_refusal(app.config)

    @app.after_request
    def _log_requests(response: Response) -> Response:
        _log_request_timing(response)
        return _finish_response(response, app.config)

    app.after_request(_include_config_recovery_notice)

    app.errorhandler(Exception)(_handle_error)

    app.teardown_appcontext(close_request_db)

    @app.after_request
    def _review_confirmed_species(response: Response) -> Response:
        db = g.get("db")
        if response.status_code < 400 and db and getattr(db, "review_tagged_ids", None):
            from representative_jobs import follow
            g.automatic_job = True
            follow(get_runner(), db._db_path, db.catalog_key, app.config["THUMB_CACHE_DIR"], db.review_tagged_ids)
        return response

    @app.before_request
    def _enforce_api_v1_token() -> ErrorResponse | None:
        if not request.path.startswith("/api/v1/"):
            return None
        expected = app.config.get("API_TOKEN")
        if not expected:
            # No token configured → deny all v1 traffic.
            return json_error("API token not configured", 401)
        supplied = request.headers.get("X-Vireo-Token", "")
        # ``secrets.compare_digest`` raises ``TypeError`` when either str
        # operand contains a non-ASCII code point, which would surface as a
        # 500 for an attacker-supplied token — encode to bytes so a bogus
        # header is a plain 401 like any other wrong value.
        if not secrets.compare_digest(supplied.encode("utf-8"), expected.encode("utf-8")):
            return json_error("Invalid or missing X-Vireo-Token", 401)
        return None

    app.before_request(_reject_non_object_json_body)
    app.before_request(_watch_request)

    @app.before_request
    def _reserve_workspace_mutation() -> None:
        if request.method not in {"POST", "PUT", "PATCH", "DELETE"} or not request.path.startswith("/api/"):
            return None
        if request.endpoint in reservation_exempt_endpoints or _read_only_burst_evidence_request():
            return None
        g.nas_transfer_active = False
        if get_db().meta.get("representatives.v1.automatic") == "true":
            get_db().review_tagged_ids = set()
        with contextlib.ExitStack() as reservation:
            transferring = reservation.enter_context(get_runner().workspace_mutation(
                    get_db().catalog_key,
                    label=_mutation_label(),
                    defer_transfer_check=request.endpoint in TRANSFER_SCOPED_ENDPOINTS,
                ))
            if transferring:
                g.nas_transfer_active = True
            g.nas_workspace_mutation = reservation.pop_all()
        return None

    app.teardown_request(_release_workspace_mutation)
    app.teardown_request(_unwatch_request)
