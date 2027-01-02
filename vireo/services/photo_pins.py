"""Review and edit manual map pins without changing photo metadata or saved places."""

from __future__ import annotations

import hashlib
import json
import uuid
from typing import TYPE_CHECKING

from location_review import has_usable_coordinates

if TYPE_CHECKING:
    from sqlite3 import Row

    from db import Database
    from services.service_types import JsonDict


def _photo(row: Row, place: Row | None) -> JsonDict:
    evidence = row["evidence"]
    camera = row["latitude"] is not None and row["longitude"] is not None
    pin = None
    if evidence is not None:
        if evidence.startswith("pin:"):
            source = "pin"
            pin = {"latitude": row["reviewed_latitude"], "longitude": row["reviewed_longitude"]}
        else:
            source = "gpx" if evidence.startswith("gpx:") else "reviewed"
    elif camera:
        source = "camera"
    elif place and has_usable_coordinates(place):
        source = "assigned"
    else:
        source = "none"

    center = None
    if evidence is not None and pin is None:
        center = {"latitude": row["reviewed_latitude"], "longitude": row["reviewed_longitude"]}
    elif camera:
        center = {"latitude": row["latitude"], "longitude": row["longitude"]}
    elif place:
        center = {"latitude": place["latitude"], "longitude": place["longitude"]}
    return {
        "id": row["id"], "filename": row["filename"], "source": source, "pin": pin,
        "place": place["name"] if place else None,
        "center": center if center and has_usable_coordinates(center) else None,
        "camera_gps": camera,
        # A pin overrides camera GPS, and removing it reveals the camera point
        # again. A track or an audit correction has to be removed first.
        "can_pin": evidence is None or pin is not None,
    }


def preview(db: Database, photo_ids: list[int], *, library_scope: JsonDict | None = None) -> JsonDict | None:
    rows = db.locations.pin_review_rows(photo_ids, library=library_scope is not None)
    if len(rows) != len(photo_ids):
        return None
    places = db.locations.get_photo_leaves(photo_ids)
    photos = [_photo(rows[pid], places.get(pid)) for pid in photo_ids]
    # Include the saved review identity so a newer pin at the same coordinates
    # cannot be removed by a stale dialog.
    evidence = [(dict(rows[pid]), dict(places[pid]) if pid in places else None) for pid in photo_ids]
    # A Library preview cannot authorize a write in a different view or in
    # Browse, which has its own workspace visibility rules.
    owner = [db.library.catalog(), library_scope] if library_scope is not None else db.catalog_key
    token = hashlib.sha256(json.dumps([owner, evidence], sort_keys=True).encode()).hexdigest()
    return {"photos": photos, "token": token}


def apply(db: Database, review: JsonDict, selected: list[int], point: tuple[float, float] | None) -> bool:
    """In the preview's write transaction, update the checked photos together."""
    if point is None:
        eligible = {p["id"] for p in review["photos"] if p["pin"] is not None}
    else:
        eligible = {p["id"] for p in review["photos"] if p["can_pin"]}
    if not selected or not eligible.issuperset(selected):
        return False
    db.locations.remove_manual_pins(selected)
    if point is not None:
        # The audit can remove a single placement across photos in a folder.
        db.audit.apply_gps_review(selected, "pin:" + uuid.uuid4().hex, *point)
    return True
