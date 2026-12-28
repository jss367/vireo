"""Match one outing against confirmed birds in the active Library view."""

from __future__ import annotations

import re
from collections import defaultdict
from datetime import UTC, datetime
from typing import TYPE_CHECKING
from uuid import uuid4

from ebird_names import reviewed_relationship
from library_view import digest, positive
from location_review import distance_meters, has_usable_coordinates
from services import ebird_api, library_life_list
from services.library_views import ResolvedView

if TYPE_CHECKING:
    from db import Database
    from repositories.library_views import Relation
    from services.service_types import JsonDict
    from services.visual_scope import VisualScope


def _only(db: Database, ids: list[int]) -> Relation:
    return db.library.relation([{"field": "photo_ids", "value": ids}])


def _winners(db: Database, photos: list[JsonDict], point: JsonDict | None, radius: int) -> dict[str, JsonDict]:
    """Prefer a known position in range. Offer unlocated photos only for manual review."""
    near: list[int] = []
    unknown: list[int] = []
    by_id = {p["id"]: p for p in photos}
    distances = {}
    for pid, photo in by_id.items():
        if not point or not has_usable_coordinates(photo):
            unknown.append(pid)
        else:
            meters = distance_meters(point, photo)
            if meters <= radius * 1000:
                near.append(pid)
                distances[pid] = round(meters)
    winners = {}
    for ids in (unknown, near):
        if not ids:
            continue
        for row in library_life_list.page(db, _only(db, ids), {}, -1, 1)["groups"]:
            pid = row["id"]
            photo = by_id[pid]
            winners[row["identity"]] = dict(photo_id=pid, filename=photo["filename"], timestamp=photo["timestamp"],
                                             meters=distances.get(pid), tied=bool(row.get("tied")),
                                             identity=row["identity"], revision=digest(photo))
    return winners


def _align(groups: list[JsonDict], taxa: list[JsonDict]) -> tuple[dict[str, JsonDict], list[JsonDict]]:
    """Never infer a species from a common name, a split, or a broader checklist entry."""
    exact = {row["scientific_name"].casefold(): row["code"] for row in taxa if row["category"] == "species"}
    codes = set(exact.values())
    found: dict[str, list[JsonDict]] = defaultdict(list)
    extra = []
    for group in groups:
        if (group.get("taxonomic_class") or {}).get("name") != "Aves":
            continue
        relation = reviewed_relationship(group)
        if relation and relation["relationship"] != "match":
            extra.append(dict(group, state="split"))
            continue
        code = relation["targets"][0]["species_code"] if relation else exact.get(group["scientific_name"].casefold())
        if code is not None and code in codes:
            found[code].append(group)
        else:
            extra.append(dict(group, state="local"))
    for matches in found.values():
        if len(matches) > 1:
            extra.extend(dict(group, state="split") for group in matches)
    return {code: rows[0] for code, rows in found.items() if len(rows) == 1}, extra


def _revision(photo: str, sub: str, row: JsonDict) -> str:
    return digest([photo, sub, row.get("identity"), row.get("code"), row.get("label")])


def compare(db: Database, visual: VisualScope, body: JsonDict, key: str) -> JsonDict:
    source, radius = body.get("library_source"), body.get("radius", 3)
    if not isinstance(source, dict) or type(radius) is not int or not 1 <= radius <= 100:
        raise ValueError("Choose a Library view and a radius of 1 to 100 km.")
    visit = ebird_api.fetch(body.get("checklist"), key)
    start, end = visit["start"].isoformat(), visit["end"].isoformat()
    with db.transaction():
        db.hold_read_snapshot()
        view = ResolvedView(db, source, visual)
        window = db.library.checklist_window(view.rel, start, end)
        groups = library_life_list.checklist_groups(db, window, order="name", names="ebird")
        photos = db.library.checklist_photos(db.library.publishable_sightings(window))
        winners = _winners(db, photos, visit["point"], radius)
        marks = db.photo_exports.ebird_marks(visit["id"])
        catalog = db.library.catalog()
    matches, extra = _align(groups, visit["taxa"])
    rows = []
    for taxon in visit["taxa"]:
        code = taxon["code"]
        group = matches.get(code)
        winner = winners.get(group["identity"]) if group else None
        if winner:
            state = "review" if not visit["timed"] or winner["meters"] is None or winner["tied"] else "ready"
        elif group:
            state = "unavailable"
        else:
            state = "missing" if taxon["category"] == "species" else "other"
        mark = marks.get(code)
        row = dict(taxon, **(winner or {}), state=state, mark=mark["operation"] if mark else None)
        if winner:
            row["revision"] = _revision(winner["revision"], visit["id"], row)
        if mark:
            row.update(mark_photo_id=mark["photo_id"], mark_filename=mark["filename"])
        rows.append(row)
    for group in extra:
        winner = winners.get(group["identity"])
        if winner:
            rows.append(dict(label=group["label"], scientific_name=group["scientific_name"],
                             state=group["state"], **winner))
    return dict(catalog=catalog, checklist=visit["id"], place=visit["place"], start=start, end=end,
                timed=visit["timed"], located=bool(visit["point"]), radius=radius, rows=rows)


def _validate(db: Database, sub: str, rows: list[JsonDict]) -> dict[int, str]:
    ids = [positive(row.get("photo_id")) for row in rows]
    rel = db.library.publishable_sightings(_only(db, ids))
    photos = {p["id"]: digest(p) for p in db.library.checklist_photos(rel)}
    members = {(r["id"], r["identity"]) for r in db.library.checklist_members(rel)}
    marks = db.photo_exports.ebird_marks(sub)
    used = {mark["photo_id"] for mark in marks.values()}
    names = {}
    for pid, row in zip(ids, rows, strict=True):
        label = row.get("label")
        if (pid not in photos or row.get("revision") != _revision(photos[pid], sub, row) or not isinstance(row.get("identity"), str)
                or (pid, row["identity"]) not in members or not isinstance(label, str) or not 0 < len(label) <= 200
                or not isinstance(row.get("code"), str) or not re.fullmatch("[a-z0-9]{1,32}", row["code"])):
            raise ValueError("The photo or species changed. Compare the checklist again.")
        if pid in used or row["code"] in marks:
            raise ValueError("This photo or species is already marked uploaded on this checklist.")
        names[pid] = label
    return names


def export_options(db: Database, body: JsonDict, ids: list[int]) -> JsonDict:
    if "ebird" not in body:
        return {}
    info = body["ebird"]
    if (not isinstance(info, dict) or not body.get("library_manifest") or body.get("format") != "jpg"
            or info.get("catalog") != db.library.catalog() or not isinstance(info.get("photos"), list)
            or not all(isinstance(r, dict) for r in info["photos"]) or len(info["photos"]) != len(ids)):
        raise ValueError("Review the selected eBird JPEGs again.")
    sub = ebird_api.checklist_id(info.get("checklist"))
    names = _validate(db, sub, info["photos"])
    if set(names) != set(ids):
        raise ValueError("Choose a single primary species per eBird photo.")
    return dict(ebird_names=names, ebird_checklist=sub)


def mark(db: Database, body: JsonDict) -> str | None:
    """Only an explicit user confirmation records an upload. Export never does."""
    sub = ebird_api.checklist_id(body.get("checklist"))
    row = body.get("row")
    if db.library.catalog() != body.get("catalog") or not isinstance(row, dict) or not isinstance(row.get("code"), str):
        raise ValueError("Refresh this checklist in the current catalog.")
    with db.transaction(immediate=True):
        current = db.photo_exports.ebird_marks(sub).get(row["code"])
        if current:
            if current["operation"] != row.get("mark") or not db.library.contains(current["photo_id"]):
                raise ValueError("This upload mark changed. Refresh the comparison.")
            db.photo_exports.clear_ebird_mark(current["operation"])
            return None
        if row.get("mark") is not None:
            raise ValueError("Refresh the comparison before marking this upload.")
        _validate(db, sub, [row])
        operation = str(uuid4())
        db.photo_exports.publish(operation, "eBird", datetime.now(UTC).isoformat(), [
            dict(photo_id=row["photo_id"], status="Marked uploaded",
                 details=dict(checklist=sub, code=row["code"], species=row["label"])),
        ])
        return operation
