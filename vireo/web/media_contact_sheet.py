"""``/api/photos/contact-sheet``: several photos on one labeled JPEG.

The route gets display previews or upright unedited frames from the preview
server. For subject views it frames the primary animal with ``subject_framing``.
It hands the cells to ``services.contact_sheet`` to draw. No edits are saved.

Every requested photo gets a cell and an entry in the
``X-Vireo-Contact-Sheet`` header (JSON), which says for each cell whether it
holds an image, what the image shows and where its pixels came from, so a
caller never mistakes a cell of words for a photo.
"""

from __future__ import annotations

import io
import json
import logging
from typing import TYPE_CHECKING

from flask import Response, request
from PIL import Image
from services.contact_sheet import (
    MAX_COLUMNS,
    MAX_SHEET_PHOTOS,
    SheetCell,
    autofocus_pair,
    compose_contact_sheet,
    fit_for_sheet,
    subject_views,
)
from web.request_args import parse_selection_photo_ids

if TYPE_CHECKING:
    from sqlite3 import Row

    from db import Database
    from flask.typing import ResponseReturnValue
    from services.service_types import JsonDict, JsonError
    from web.media_previews import _PreviewServer
    from web.web_types import GetDb

log = logging.getLogger(__name__)

#: The preview tier every cell is drawn from.
SHEET_PREVIEW_SIZE = 1920
#: Padding around the animal, as a fraction of its box, and the cell's shape.
SUBJECT_MARGIN = 0.35
SUBJECT_ASPECT = (3.0, 2.0)
#: Recipe fields that make the edited preview's geometry differ from the
#: upright, unedited frame that subject boxes are fractions of.
_GEOMETRY_FIELDS = ("crop", "rotation", "straighten", "flip")
_LABELS_ON = {"", "1", "true", "yes", "on"}
_LABELS_OFF = {"0", "false", "no", "off"}
_MAX_ID = 2**63 - 1


def _requested_ids(raw: str | None) -> list[int]:
    """The ordered, deduplicated ids of ``photo_ids=1,2,3``; ``ValueError`` when malformed."""
    parts = [part.strip() for part in (raw or "").split(",") if part.strip()]
    if not parts:
        raise ValueError("photo_ids required: a comma-separated list such as 12,15,19")
    ids: list[int] = []
    for part in parts:
        if not part.isascii() or not part.isdigit() or not 1 <= int(part) <= _MAX_ID:
            raise ValueError("photo_ids must be comma-separated positive integers")
        if int(part) not in ids:
            ids.append(int(part))
    if len(ids) > MAX_SHEET_PHOTOS:
        raise ValueError(
            f"A contact sheet holds at most {MAX_SHEET_PHOTOS} photos; ask for the rest in another request"
        )
    return ids


def _requested_layout() -> tuple[str, int | None, bool]:
    """``(view, columns, labels)`` from the query; ``ValueError`` when invalid."""
    view = (request.args.get("view") or "subject").strip().lower()
    if view not in ("subject", "frame", "source"):
        raise ValueError("view must be 'subject', 'frame' or 'source'")
    columns: int | None = None
    raw_columns = (request.args.get("columns") or "").strip()
    if raw_columns:
        if not raw_columns.isascii() or not raw_columns.isdigit() or not 1 <= int(raw_columns) <= MAX_COLUMNS:
            raise ValueError(f"columns must be between 1 and {MAX_COLUMNS}")
        columns = int(raw_columns)
    labels = (request.args.get("labels") or "").strip().lower()
    if labels not in _LABELS_ON | _LABELS_OFF:
        raise ValueError("labels must be on or off")
    return view, columns, labels in _LABELS_ON


def _label_lines(position: int, photo: Row, note: str | None) -> tuple[str, str]:
    facts: list[str] = []
    if photo["flag"] and photo["flag"] != "none":
        facts.append(str(photo["flag"]))
    if photo["rating"]:
        facts.append(f"{photo['rating']} stars")
    if note:
        facts.append(note)
    return f"{position}. id {photo['id']}  {photo['filename']}", " | ".join(facts)


class ContactSheetRoutes:
    """The contact-sheet view, built around the blueprint's preview server."""

    def __init__(self, get_db: GetDb, json_error: JsonError, previews: _PreviewServer) -> None:
        self._get_db = get_db
        self._json_error = json_error
        self._previews = previews

    def _subject_source(self, db: Database, photo_id: int) -> tuple[bytes | None, str, str | None, bool]:
        """Return pixels, origin, note and whether unedited coordinates apply."""
        recipe = db.get_photo_edit_recipe(photo_id) or {}
        if not any(recipe.get(field) for field in _GEOMETRY_FIELDS):
            data, why = self._previews.preview_jpeg(photo_id, SHEET_PREVIEW_SIZE)
            return data, "preview", None if data else why, True
        # Both boxes and autofocus refer to the upright, unedited frame.
        data = self._previews.source_frame_jpeg(photo_id, SHEET_PREVIEW_SIZE)
        if data is not None:
            return data, "unedited_frame", "unedited pixels", True
        data, why = self._previews.preview_jpeg(photo_id, SHEET_PREVIEW_SIZE)
        note = "unedited frame unavailable, edited preview shown whole" if data else why
        return data, "preview", note, False

    def _cell(self, db: Database, position: int, photo: Row, view: str) -> tuple[SheetCell, JsonDict]:
        """One photo's cell and the facts the response header reports for it."""
        from focus_point import focus_point
        from subject_framing import frame_subject
        from subjects import retained

        photo_id = photo["id"]
        animals = retained(db, photo_id) if view == "subject" else []
        animal = animals[0] if animals else None
        focus = focus_point(photo["exif_data"]) if view == "subject" and not animal else None
        if animal or focus:
            data, pixels, note, aligned = self._subject_source(db, photo_id)
            if not aligned:
                animal = focus = None
        elif view == "source":
            # An edited fallback could hide exactly the pose the reviewer needs.
            data = self._previews.source_frame_jpeg(photo_id, SHEET_PREVIEW_SIZE)
            pixels, note = "unedited_frame", None
            if data is None:
                note = "unedited frame unavailable"
        else:
            data, why = self._previews.preview_jpeg(photo_id, SHEET_PREVIEW_SIZE)
            pixels, note = "preview", None if data else why
            if data and view == "subject":
                note = "no animal detected, whole frame"
        facts: JsonDict = {
            "position": position, "photo_id": photo_id, "filename": photo["filename"],
            "status": "unavailable", "shown": None, "pixels": None, "detection_id": None, "note": note,
        }
        image = inset = crop = None
        if data is not None:
            try:
                with Image.open(io.BytesIO(data)) as frame:
                    if animal is not None:
                        try:
                            crop = frame_subject({k: float(animal[f"box_{k}"]) for k in "xywh"},
                                                 frame.size, SUBJECT_MARGIN, SUBJECT_ASPECT)["crop"]
                        except ValueError:
                            note = facts["note"] = "subject box unusable, whole frame"
                    if crop is not None:
                        image, inset = subject_views(frame, crop)
                    elif focus:
                        image = autofocus_pair(frame, (focus.x, focus.y))
                        facts["autofocus"] = [focus.x, focus.y]
                        note = facts["note"] = "no animal detected, camera focus on right"
                    else:
                        image = fit_for_sheet(frame)
            except OSError:
                log.warning("Contact sheet could not decode photo %s", photo_id, exc_info=True)
                note = "the preview could not be decoded"
        if image is None:
            reason = note or "no preview could be made"
            if data is None:
                reason = f"{reason}; the original may be offline and no preview is cached"
            facts["note"] = reason
            words = f"Photo {photo_id} ({photo['filename']}): image unavailable. {reason}"
            return SheetCell(_label_lines(position, photo, "image unavailable"), failure=words), facts
        facts.update(status="ok", shown="subject" if crop is not None else "frame", pixels=pixels,
                     detection_id=animal["id"] if crop is not None and animal is not None else None)
        return SheetCell(_label_lines(position, photo, note), image, inset, crop), facts

    def serve_contact_sheet(self) -> ResponseReturnValue:
        """One JPEG holding a cell per photo of ``photo_ids``, in that order.

        Query: ``photo_ids`` (comma-separated, at most ``MAX_SHEET_PHOTOS``,
        each visible in the library), ``view`` (``subject``, the
        default, ``frame`` for the display preview or ``source`` for the
        upright frame without edits),
        ``columns`` and ``labels`` (on by default). A photo whose image is
        unavailable keeps its cell, which says so, and the
        ``X-Vireo-Contact-Sheet`` header lists every cell's status.
        """
        db = self._get_db()
        try:
            requested = _requested_ids(request.args.get("photo_ids"))
            view, columns, labels = _requested_layout()
        except ValueError as exc:
            return self._json_error(str(exc))
        photo_ids, error = parse_selection_photo_ids(
            db, {"photo_ids": requested}, json_error=self._json_error, limit=MAX_SHEET_PHOTOS,
        )
        if error is not None:
            return error
        cells: list[SheetCell] = []
        facts: list[JsonDict] = []
        try:
            for position, photo_id in enumerate(photo_ids, start=1):
                photo = db.photos.get(photo_id, verify_workspace=True)
                if photo is None:
                    return self._json_error(f"Photo {photo_id} does not belong to the library", 403)
                cell, cell_facts = self._cell(db, position, photo, view)
                cells.append(cell)
                facts.append(cell_facts)
            sheet = compose_contact_sheet(cells, columns=columns, labels=labels)
        finally:
            for cell in cells:
                for held in (cell.image, cell.inset):
                    if held is not None:
                        held.close()
        response = Response(sheet.jpeg, mimetype="image/jpeg")
        response.headers["Cache-Control"] = "no-store"
        response.headers["X-Vireo-Contact-Sheet"] = json.dumps({
            "view": view, "columns": sheet.columns, "rows": sheet.rows, "size": [sheet.width, sheet.height],
            "unavailable": sum(1 for cell_facts in facts if cell_facts["status"] != "ok"), "cells": facts,
        })
        return response
