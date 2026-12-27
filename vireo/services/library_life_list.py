"""Use the Library's exact confirmed-species membership for every Life List read."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING

from ebird_names import add_ebird_names
from services import library_highlights

if TYPE_CHECKING:
    from db import Database
    from repositories.library_views import Relation
    from services.service_types import JsonDict


def _names(db: Database, rows: list[JsonDict], names: str) -> None:
    if names not in ("common", "scientific", "ebird"):
        raise ValueError("Unknown Life List names")
    if names == "ebird":
        classes = db.species_curation.get_class_ancestors({item["taxon_id"] for item in rows})
        for row in rows:
            row.update(taxon_rank="species", taxonomic_class=classes.get(row["taxon_id"]))
        add_ebird_names(rows)
    for row in rows:
        field = "scientific_name" if names == "scientific" else "ebird_common_name"
        row["label"] = row.get(field) or row["label"]


def checklist_groups(db: Database, rel: Relation, *, order: str, names: str) -> list[JsonDict]:
    """The entire confirmed checklist, including species without an available cover."""
    groups = db.library.summary_groups(rel, "life-list", -1, 0, "", life_order=order)["groups"]
    _names(db, groups, names)
    return groups


def page(db: Database, rel: Relation, body: JsonDict, size: int, number: int) -> JsonDict:
    """Chronological and count sorts must apply before pagination, including saved views."""
    order = body.get("life_order", "name")
    if not isinstance(order, str):
        raise ValueError("Unknown Life List order")
    offset = (number - 1) * size
    result = db.library.summary_groups(
        rel, "life-list", size, offset, str(body.get("term", ""))[:120], life_order=order,
    )
    groups = result["groups"]
    _names(db, groups, body.get("life_names", "common"))
    mode = body.get("life_mode")
    if mode in ("checklist", "explorer"):
        # Only the photo views and checklist downloads need ranked covers.
        for row in groups:
            del row["id"], row["folder_status"]
        if mode == "checklist" and groups:
            places = {row["identity"]: [] for row in groups}
            for place in db.library.checklist_places(rel, list(places)):
                places[place["identity"]].append(place["name"])
            for row in groups:
                row["locations"] = places[row["identity"]]
    else:
        library_highlights.apply_covers(db, rel, groups)
    if order == "first":
        for i, row in enumerate(groups, start=offset + 1):
            row["life_number"] = i
    return result


def explorer(db: Database, rel: Relation, *, tree: bool) -> JsonDict:
    """Reference taxonomy is global. Sightings and thumbnails come only from this view."""
    rows = db.library.summary_groups(rel, "life-list", -1, 0, "")["groups"]
    extra = []
    photos = {}
    if tree:
        extra = [dict(row) for row in db.library.checklist_other_taxa(rel)]
        classes = db.species_curation.get_class_ancestors({r["taxon_id"] for r in extra})
        for row in extra:
            row.update({
                "class": classes.get(row["taxon_id"]),
                "reason": "higher_rank" if row["taxon_rank"] else "unmatched",
                "filter_token": json.dumps({"identity": row["identity"], "name": row["name"]}),
            })
    else:
        library_highlights.apply_covers(db, rel, rows)
        names = db.photos.get_filenames([r["id"] for r in rows])
        photos = {r["taxon_id"]: {
            "id": r["id"], "identity": r["identity"], "filename": names[r["id"]][1],
        } for r in rows}
    return {"found": {r["taxon_id"] for r in rows}, "uncounted": extra, "photos": photos}


def export(
    db: Database, rel: Relation, *, names: str, all_photos: bool, include_locations: bool,
) -> JsonDict:
    """Finish numbering and choosing covers before handing off to the shared file writers."""
    rows = page(db, rel, {"life_names": names, "life_order": "first"}, -1, 1)["groups"]
    covers = db.photos.get_by_ids([row["id"] for row in rows])
    entries = {}
    for row in rows:
        cover = covers[row["id"]]
        best = {key: cover[key] for key in ("id", "filename", "timestamp", "quality_score")}
        best["is_life_list_photo"] = True
        entries[row["identity"]] = {
            "number": row["life_number"], "species": row["label"], "photo_count": row["total"],
            "first_seen": row["first_seen"], "last_seen": row["last_seen"],
            "taxon_id": row["taxon_id"], "scientific_name": row["scientific_name"],
            "common_name": row["common_name"], "locations": [], "best": best, "photos": [],
        }
    if include_locations:
        for place in db.library.checklist_places(rel):
            entries[place["identity"]]["locations"].append(place["name"])
    if all_photos:
        for member in db.library.checklist_members(rel):
            photo = dict(member)
            entry = entries[photo.pop("identity")]
            photo["is_life_list_photo"] = photo["id"] == entry["best"]["id"]
            entry["photos"].append(photo)
    return {"species": list(entries.values()), "meta": {"species_count": len(entries)}}
