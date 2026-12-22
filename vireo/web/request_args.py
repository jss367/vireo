"""Request-argument parsers and scope guards shared by photo route groups.

Browse, collections, filters, predictions, selection, dashboard and the job
launchers read the same query parameters and body fields (boolean flags, the
universal-filter ``rules`` tree, the ``visual`` clause, collection ids,
selection ``photo_ids``). Parsing them in one place keeps every endpoint's
400s and scoping identical as those groups move into their own blueprints.

The ``request_*`` parsers (including the ``flag`` / ``location_status``
filters) read ``flask.request`` and raise ``ValueError`` for the caller to
turn into a 400. Helpers that must answer with a response take the app's
``json_error`` as a keyword argument, the same convention as
``services.pipeline_launch.resolve_remote_archive_target``.
"""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Literal, TypedDict

from flask import request
from services.missing_originals import (
    resolve_folder_id as resolve_missing_originals_folder_id,
)
from services.visual_scope import (
    VISUAL_COLLECTION_MSG,
    coerce_collection_id,
    collection_row,
    inject_active_visual_model,
    validate_visual_arg,
)

if TYPE_CHECKING:
    from collections.abc import Iterable

    from db import Database
    from services.service_types import ErrorResponse, JsonDict, JsonError
    from services.visual_scope import RuleTree, VisualClause

# Largest photo selection the Browse selection panels will act on. Owned here
# rather than inline so the producer (``/api/selection/*``, which reads a
# selection) and the consumers (``/api/predictions/batch-*``, which write one)
# are bounded by the same number. A batch payload is validated in photos, not
# in prediction ids, precisely so it cannot be tighter than what the producer
# is allowed to emit for that selection.
MAX_SELECTION_PHOTOS = 1000


# Page-size cap for the paginated photo listings (Browse, ``/api/photos``,
# collection photos), so every listing clamps ``per_page`` to the same bound.
MAX_PER_PAGE = 500

# A focused lookup may be asked about several photos at once (every frame
# of the stack Browse is holding onto). Bursts are runs of frames, not
# catalogs, so this is a sanity bound on the request rather than a policy
# limit — each candidate is one more ID in one ranking query.
MAX_FOCUS_PHOTO_IDS = 200


def too_many_photo_ids(count: int, limit: int, *, name: str = "photo_ids") -> str:
    """The error for a ``photo_ids`` list over a route's limit.

    It names how many ids arrived and how many the route takes, so a caller
    can split the list into requests that fit. ``name`` is the request field
    when it is not ``photo_ids``.
    """
    return f"too many {name}: {count} sent, at most {limit} per request"


def request_bool_arg(name: str) -> bool:
    """Return whether query param ``name`` holds a truthy flag value."""
    raw = request.args.get(name, "")
    return str(raw).strip().lower() in {"1", "true", "yes", "on"}


def request_flag_filter() -> Literal["none", "flagged", "rejected"] | None:
    """Parse the optional ``flag`` query param (``none``/``flagged``/``rejected``)."""
    flag = request.args.get("flag", None)
    if flag in (None, ""):
        return None
    if flag not in ("none", "flagged", "rejected"):
        raise ValueError("flag must be 'none', 'flagged', or 'rejected'")
    return flag


def request_location_status_filter() -> str | None:
    """Parse the optional ``location_status`` coordinate-source query parameter."""
    value = (request.args.get("location_status") or "").strip().lower()
    if not value:
        return None
    if value not in {"reviewed_gps", "exif", "assigned", "none"}:
        raise ValueError(
            "location_status must be 'reviewed_gps', 'exif', 'assigned', or 'none'"
        )
    return value


def request_rules_arg() -> RuleTree | None:
    """Parse the optional ``rules`` query param (a JSON universal-filter
    rule tree). Returns None when absent; raises ValueError on invalid
    JSON so callers surface a 400. The active visual model is injected
    exactly as /api/photos/query does, keeping every rules-accepting
    endpoint's notion of "has a visual index" consistent.
    """
    raw = request.args.get("rules")
    if not raw:
        return None
    try:
        rules = json.loads(raw)
    except ValueError as exc:
        raise ValueError("rules must be valid JSON") from exc
    return inject_active_visual_model(rules)


def request_visual_arg() -> VisualClause | None:
    """Parse the optional ``visual`` query param (JSON clause)."""
    raw = request.args.get("visual")
    if not raw:
        return None
    try:
        parsed = json.loads(raw)
    except ValueError as exc:
        raise ValueError("visual must be valid JSON") from exc
    return validate_visual_arg(parsed)


def request_missing_originals_folder_id(db: Database) -> int | None:
    """Read the Missing Originals ``folder_id`` scope from the query or body.

    A JSON body's ``folder_id`` wins over the query param. Returns ``None``
    for the workspace-wide scope; raises ``ValueError`` for a non-integer and
    ``LookupError`` when the folder is not in the active workspace.
    """
    folder_id = request.args.get("folder_id")
    if request.is_json:
        body = request.get_json(silent=True) or {}
        if "folder_id" in body:
            folder_id = body.get("folder_id")
    return resolve_missing_originals_folder_id(db, folder_id)


class DashboardScope(TypedDict):
    """The Dashboard scope, as ``services.dashboard_stats`` takes it."""

    folder_id: int | None
    collection_id: int | None
    date_from: str | None
    date_to: str | None


def dashboard_scope_args() -> DashboardScope:
    """Read the Dashboard's folder/collection/date scope query params."""
    return {
        "folder_id": request.args.get("folder_id", None, type=int),
        "collection_id": request.args.get("collection_id", None, type=int),
        "date_from": request.args.get("date_from", None),
        "date_to": request.args.get("date_to", None),
    }


def focus_candidate_ids(focus_photo_id: int | None, focus_photo_ids: Iterable[int] | None) -> list[int]:
    """The photos a focused request may be placed by, in caller order.

    ``focus_photo_id`` stays first when both are given: it is the card
    the caller actually wants, and the list is its fallback.
    """
    candidates: list[int] = []
    for pid in ([focus_photo_id] if focus_photo_id is not None else []) + list(
        focus_photo_ids or []
    ):
        if pid not in candidates:
            candidates.append(pid)
    return candidates


def reject_visual_collection(db: Database, collection_id: object, *, json_error: JsonError) -> ErrorResponse | None:
    """Reject a visual collection or a fixed review outside its window.

    A partial review must be reopened with the original membership before a
    rules-only consumer can display or operate on it.

    The consumers that call ``db.collections.get_photos`` /
    ``collection_photo_ids`` (pipeline stages, sharpness/cull/classify/
    regroup/masks jobs, predictions-compare, the Misses legacy API, import
    preview) evaluate ``rules`` only. A visual-only collection would
    otherwise silently scope those runs to every metadata-matching
    photo instead of the visually-matched subset. Pickers hide these
    collections too, but this is the source-of-truth boundary check.

    Coerce the raw JSON value before the ``visual_json`` lookup:
    SQLite's ``WHERE id = ?`` still matches integer id 1 when handed
    ``"1"`` or ``True``, so an early ``isinstance`` bail-out would let
    a string- or bool-typed id skip the guard and hit the rules-only
    path anyway. Return a 400 on an
    unparseable id so callers can't silently widen the scope.
    """
    coerced = coerce_collection_id(collection_id)
    if coerced is None:
        return None
    if coerced is False:
        return json_error("collection_id must be an integer", 400)
    row = collection_row(db, coerced)
    if row is not None and db.collections.needs_review_window(coerced):
        return json_error("Open this selection from Library tools → Reopen review to see all its photos.", 409)
    if row is not None and row["visual_json"] is not None:
        return json_error(VISUAL_COLLECTION_MSG, 400)
    return None


def parse_selection_photo_ids(
    db: Database, body: JsonDict, *, json_error: JsonError, limit: int | None = MAX_SELECTION_PHOTOS,
) -> tuple[list[int], ErrorResponse | None]:
    """Validate a selection payload's ``photo_ids``.

    Returns ``(photo_ids, None)`` or ``([], error_response)``. Shared by
    the keyword and prediction selection panels so both enforce the same
    cap and workspace scoping — a selection that is safe to read keywords
    for is exactly the selection that is safe to read predictions for.
    """
    raw_ids = body.get("photo_ids", [])
    if not isinstance(raw_ids, list) or not raw_ids:
        return [], json_error("photo_ids required")

    photo_ids: list[int] = []
    seen: set[int] = set()
    for raw in raw_ids:
        if isinstance(raw, bool) or not isinstance(raw, int):
            return [], json_error("photo_ids must be integers")
        if raw not in seen:
            photo_ids.append(raw)
            seen.add(raw)
    if not photo_ids:
        return [], json_error("photo_ids required")
    if limit is not None and len(photo_ids) > limit:
        return [], json_error(too_many_photo_ids(len(photo_ids), limit), 400)

    visible_ids = set(db.photo_visibility.visible_photo_ids(photo_ids))
    for pid in photo_ids:
        if pid not in visible_ids:
            return [], json_error(
                f"Photo {pid} does not belong to the active workspace", 403
            )
    return photo_ids, None
