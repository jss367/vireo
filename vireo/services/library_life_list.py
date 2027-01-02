"""Use the Library's exact confirmed-species membership for every Life List read."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING

import aba_checklist
import config as cfg
from ebird_names import add_ebird_names, catalog_names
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


ABA_ORDER = "aba"
# "all" keeps every species, "none" the ones with no code, "3+" a code of 3 or
# higher, and a digit that code alone.
ABA_FILTERS = ("all", "none", "3+", "1", "2", "3", "4", "5", "6")


def _keeps(choice: str, code: int | None) -> bool:
    if choice == "all":
        return True
    if choice == "none":
        return code is None
    if choice == "3+":
        return code is not None and code >= 3
    return code == int(choice)


def _add_aba_codes(db: Database, rows: list[JsonDict], checklist: aba_checklist.Checklist) -> None:
    """Give each bird its code and the checklist entry the code was read from.

    Only a bird is looked up, so a plant or insect that shares a scientific
    name with a bird gets no code.
    """
    classes = db.species_curation.get_class_ancestors({row["taxon_id"] for row in rows})
    for row in rows:
        bird = (classes.get(row["taxon_id"]) or {}).get("name") == "Aves"
        entry = checklist.match(row["scientific_name"], (row["label"], row["common_name"])) if bird else None
        row["aba_code"] = entry.code if entry else None
        row["aba_entry"] = f"{entry.common_name} ({entry.scientific_name})" if entry else None


def _number(rows: list[JsonDict], start: int) -> None:
    for i, row in enumerate(rows, start=start):
        row["life_number"] = i


def _groups(
    db: Database, rel: Relation, *, size: int, offset: int, term: str, order: str, aba: str, codes: bool, names: str,
) -> JsonDict:
    """One page of species rows, in ``order``, kept by the ABA code filter ``aba``.

    SQL orders and pages the rows unless the order or the filter reads a code.
    Codes are not in the catalog, so those two read every row, add its code,
    then filter, sort and page here. A life number is a row's place in life
    order before the code filter, so a filtered list keeps each species' number.
    """
    if aba not in ABA_FILTERS:
        raise ValueError("Unknown ABA code filter")
    by_code = order == ABA_ORDER or aba != "all"
    checklist = aba_checklist.installed() if by_code or codes else None
    if by_code and checklist is None:
        raise ValueError("Download the ABA Checklist to sort or filter by ABA code.")
    aliases = catalog_names(db) if term or (names == "ebird" and order in ("name", ABA_ORDER)) else {}
    if not by_code:
        result = db.library.summary_groups(
            rel, "life-list", size, offset, term, life_order=order, names=names, aliases=aliases,
        )
        if order == "first":
            _number(result["groups"], offset + 1)
        if checklist is not None:
            _add_aba_codes(db, result["groups"], checklist)
        return result
    assert checklist is not None
    rows = db.library.summary_groups(
        rel, "life-list", -1, 0, term, life_order="name" if order == ABA_ORDER else order, names=names, aliases=aliases,
    )["groups"]
    if order == "first":
        _number(rows, 1)
    _add_aba_codes(db, rows, checklist)
    kept = [row for row in rows if _keeps(aba, row["aba_code"])]
    if order == ABA_ORDER:
        # Rarest first, species with no code last. The sort is stable, so
        # each code keeps the name order SQL gave it.
        kept.sort(key=lambda row: (row["aba_code"] is None, -(row["aba_code"] or 0)))
    shown = kept[offset:offset + size] if size > 0 else kept
    return {"groups": [dict(row, groups_total=len(kept)) for row in shown],
            "card_total": len(kept), "species_total": len(rows)}


def checklist_groups(db: Database, rel: Relation, *, order: str, names: str) -> list[JsonDict]:
    """The entire confirmed checklist, including species without an available cover."""
    groups = _groups(db, rel, size=-1, offset=0, term="", order=order, aba="all", codes=False, names=names)["groups"]
    _names(db, groups, names)
    return groups


def page(db: Database, rel: Relation, body: JsonDict, size: int, number: int) -> JsonDict:
    """Chronological and count sorts must apply before pagination, including saved views."""
    order = body.get("life_order", "name")
    aba = body.get("life_aba", "all")
    if not isinstance(order, str):
        raise ValueError("Unknown Life List order")
    if not isinstance(aba, str):
        raise ValueError("Unknown ABA code filter")
    mode = body.get("life_mode")
    names = body["life_names"] if "life_names" in body else cfg.get("bird_names")
    offset = (number - 1) * size
    result = _groups(
        db, rel, size=size, offset=offset, term=str(body.get("term", ""))[:120],
        order=order, aba=aba, codes=mode == "checklist", names=names,
    )
    groups = result["groups"]
    _names(db, groups, names)
    if mode == "checklist":
        result["aba_checklist"] = aba_checklist.status()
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
