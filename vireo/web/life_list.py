"""Life List: the species list, taxonomy explorer, and list exports.

The ``/api/life-list/*`` routes back the Life List page: the numbered
species list with each species' curated photos, single-species photo
pagination, the taxonomy completeness explorer (class tree, genus leaves,
flat per-rank lists), and the JSON / CSV / text / file-list downloads.
``/api/life-list/aba-checklist*`` reports, downloads and imports the user's
copy of the ABA Checklist, which gives the checklist view its rarity codes.
"""

from __future__ import annotations

import csv
import io
import json
from collections.abc import Sequence
from datetime import UTC, datetime
from typing import TYPE_CHECKING

import aba_checklist
import config as cfg
from ebird_names import add_ebird_names, catalog_names
from flask import Blueprint, current_app, jsonify, make_response, request
from highlights_payload import build_life_list_payload
from services import library_life_list
from services.library_views import ResolvedView
from video_sightings import confirmed_rows

if TYPE_CHECKING:
    from db import Database
    from flask import Response
    from flask.typing import ResponseReturnValue
    from services.service_types import JsonDict, JsonError
    from services.visual_scope import VisualScope
    from web.web_types import GetDb

_EXPLORER_RANKS = ["order", "family", "genus", "species"]
_EXPLORER_CHILD_RANK = {"class": "order", "order": "family",
                        "family": "genus", "genus": "species"}


def _found_taxa(db: Database) -> set[int]:
    found = db.species_curation.get_life_list_taxon_ids()
    found.update(row["taxon_id"] for row in confirmed_rows(db) if row["taxon_rank"] == "species")
    return found


def _explorer_unavailable(taxonomy_ready: bool) -> JsonDict:
    """The explorer payload when there is no valid class root to show."""
    return {"taxonomy_ready": taxonomy_ready, "valid_root": False, "root": None,
            "summary": {}, "nodes": [],
            "unmatched_species": {"count": 0, "names": []},
            "uncounted_identifications": {
                "count": 0, "scoped_count": 0, "workspace_count": 0,
                "scoped": [], "workspace": [],
            },
            "classes": []}


def _explorer_tree(rows: list[JsonDict], class_id: int, found: set[int]) -> tuple[dict[str, dict[str, int]], list[JsonDict]]:
    """``(summary, top)``: per-rank counts and the class's order nodes."""
    # Build node index + children lists.
    nodes = {r["id"]: {**r, "children": [], "found_species": 0,
                       "total_species": 0} for r in rows}
    for n in nodes.values():
        pid = n["parent_id"]
        if pid in nodes and pid != n["id"]:
            nodes[pid]["children"].append(n)

    # Post-order rollup of species totals/found.
    def rollup(node: JsonDict) -> None:
        if node["rank"] == "species":
            node["total_species"] = 1
            node["found_species"] = 1 if node["id"] in found else 0
        else:
            for c in node["children"]:
                rollup(c)
                node["total_species"] += c["total_species"]
                node["found_species"] += c["found_species"]
    rollup(nodes[class_id])

    # Per-rank summary across the whole class.
    summary = {r: {"found": 0, "total": 0} for r in _EXPLORER_RANKS}
    for n in nodes.values():
        if n["rank"] in summary:
            summary[n["rank"]]["total"] += 1
            if n["found_species"] > 0:
                summary[n["rank"]]["found"] += 1

    def to_out(node: JsonDict) -> JsonDict:
        child_rank = _EXPLORER_CHILD_RANK.get(node["rank"])
        kids = list(node["children"])
        found_children = sum(1 for c in kids if c["found_species"] > 0)
        out = {
            "id": node["id"], "name": node["name"],
            "common_name": node["common_name"], "rank": node["rank"],
            "found_species": node["found_species"],
            "total_species": node["total_species"],
            "child_rank": child_rank,
            "found_children": found_children,
            "total_children": len(kids),
        }
        # Materialize tree down to genus; species leaves load on demand.
        if node["rank"] != "genus":
            out["children"] = [to_out(c) for c in sorted(
                kids, key=lambda c: (c["found_species"] == 0,
                                     (c["common_name"] or c["name"]).lower()))]
        else:
            out["children"] = []  # species fetched via leaf endpoint
        return out

    top = [to_out(c) for c in sorted(
        nodes[class_id]["children"],
        key=lambda c: (c["found_species"] == 0,
                       (c["common_name"] or c["name"]).lower()))]
    return summary, top


def _explorer_classes(
    db: Database, root: JsonDict, root_id: int | None, found: set[int], uncounted: list[JsonDict],
) -> list[JsonDict]:
    """The class selector's options for the explorer."""
    # A class represented only by a broad identification still belongs in the
    # selector. Otherwise (for example) a workspace containing only the genus
    # "Sheep" would have no Mammals option in which to review that label.
    class_seed_taxa = set(found)
    class_seed_taxa.update(
        entry["taxon_id"] for entry in uncounted
        if entry["taxon_id"] is not None
    )
    classes = db.species_curation.get_classes_for_taxa(class_seed_taxa)
    # Always include the default Aves class in the selector, regardless of the
    # currently selected root. `species_curation.get_classes_for_taxa(found)` only returns classes
    # the user has actually tagged in, so a user who tags only non-bird species
    # and then picks that class would otherwise lose Birds from the selector with
    # no in-page way back to the default view.
    default_root = root if root_id is None else db.species_curation.get_explorer_root()
    if default_root is not None and not any(
        c["id"] == default_root["id"] for c in classes
    ):
        classes.insert(0, {"id": default_root["id"],
                           "name": default_root["name"],
                           "common_name": default_root.get("common_name")})
    return classes


def _build_explorer_payload(
    db: Database, root_id: int | None = None, *, view: JsonDict | None = None,
) -> JsonDict:
    """Completeness tree (down to genus) for one class. Species leaves load
    separately via _build_explorer_species. Honest about the two failure
    states: taxonomy-not-downloaded and unmatched species."""
    root = (db.species_curation.get_explorer_root() if root_id is None
            else db.species_curation.get_taxon_by_id(root_id))
    if root is None:
        # Taxonomy absent (default lookup found no Aves class) -> not ready.
        return _explorer_unavailable(taxonomy_ready=False)
    if root["rank"] != "class":
        # Explorer roots must be class-rank; an order/family/etc. root produces a
        # semantically confusing summary (e.g. an order counting itself). The
        # taxonomy exists, but this root is not valid.
        return _explorer_unavailable(taxonomy_ready=True)

    rows = db.species_curation.get_taxon_subtree(root["id"])
    found = _found_taxa(db) if view is None else view["found"]
    summary, top = _explorer_tree(rows, root["id"], found)

    uncounted = (db.species_curation.get_life_list_uncounted_identifications()
                 if view is None else view["uncounted"])
    scoped_uncounted = [
        entry for entry in uncounted
        if entry["class"] is not None and entry["class"]["id"] == root["id"]
    ]
    # An unlinked label (or a taxon broader than class, such as the plant
    # phylum behind "Trees") cannot honestly be assigned to the selected
    # class. Surface it separately as library-wide taxonomy cleanup instead
    # of making mammals/reptiles/plants look like missing Birds entries.
    workspace_uncounted = [
        entry for entry in uncounted if entry["class"] is None
    ]
    visible_uncounted = scoped_uncounted + workspace_uncounted

    classes = _explorer_classes(db, root, root_id, found, uncounted)
    return {
        "taxonomy_ready": True,
        "valid_root": True,
        "root": {"id": root["id"], "name": root["name"],
                 "common_name": root.get("common_name"), "rank": root["rank"]},
        "summary": summary,
        "nodes": top,
        # Name-only field for API clients that read it; the page uses the
        # structured, reasoned field below.
        "unmatched_species": {
            "count": len(visible_uncounted),
            "names": [entry["name"] for entry in visible_uncounted[:200]],
        },
        "uncounted_identifications": {
            "count": len(visible_uncounted),
            "scoped_count": len(scoped_uncounted),
            "workspace_count": len(workspace_uncounted),
            "scoped": scoped_uncounted[:200],
            "workspace": workspace_uncounted[:200],
        },
        "classes": classes,
    }


def _build_explorer_species(db: Database, genus_id: int, *, view: JsonDict | None = None) -> JsonDict:
    """Found+missing species directly under a genus, found ones with a
    representative photo. Found sorted first, then missing; each alphabetical."""
    rows = [r for r in db.species_curation.get_taxon_subtree(genus_id, max_depth=1)
            if r["rank"] == "species"]
    found = _found_taxa(db) if view is None else view["found"]
    found_ids = [r["id"] for r in rows if r["id"] in found]
    photos = (db.species_curation.get_life_list_best_photo_by_taxon(found_ids)
              if view is None else view["photos"])
    names = catalog_names(db) if cfg.get("bird_names") == "ebird" else {}
    species = []
    for r in rows:
        is_found = r["id"] in found
        species.append({
            "id": r["id"], "name": r["name"], "common_name": names.get(r["id"], r["common_name"]),
            "found": is_found,
            "photo": photos.get(r["id"]) if is_found else None,
        })
    species.sort(key=lambda s: (not s["found"],
                                (s["common_name"] or s["name"]).lower()))
    return {"genus_id": genus_id, "species": species}


def _build_explorer_rank(
    db: Database, rank: str, root_id: int | None = None, *, view: JsonDict | None = None,
) -> JsonDict:
    """Flat list of all taxa at `rank` under the class root, each flagged
    found/unfound. Server-authoritative so it agrees with the summary chips."""
    if rank not in _EXPLORER_RANKS:
        rank = "family"
    root = (db.species_curation.get_explorer_root() if root_id is None
            else db.species_curation.get_taxon_by_id(root_id))
    empty = {"taxonomy_ready": root is not None, "valid_root": False,
             "rank": rank, "root": None, "found": 0, "total": 0, "items": []}
    if root is None:
        empty["taxonomy_ready"] = False
        return empty
    if root["rank"] != "class":
        return empty

    rows = db.species_curation.get_taxon_subtree(root["id"])
    found = _found_taxa(db) if view is None else view["found"]
    nodes = {r["id"]: {**r, "children": [], "found_species": 0,
                       "total_species": 0}
             for r in rows}
    for n in nodes.values():
        pid = n["parent_id"]
        if pid in nodes and pid != n["id"]:
            nodes[pid]["children"].append(n)

    def rollup(node: JsonDict) -> None:
        if node["rank"] == "species":
            node["total_species"] = 1
            node["found_species"] = 1 if node["id"] in found else 0
        else:
            for c in node["children"]:
                rollup(c)
                node["total_species"] += c["total_species"]
                node["found_species"] += c["found_species"]
    rollup(nodes[root["id"]])

    def order_label(node: JsonDict) -> str | None:
        cur = node["parent_id"]
        while cur in nodes and nodes[cur]["rank"] != "order":
            cur = nodes[cur]["parent_id"]
        if cur in nodes and nodes[cur]["rank"] == "order":
            o = nodes[cur]
            return o["common_name"] or o["name"]
        return None

    targets = [n for n in nodes.values() if n["rank"] == rank]
    found_species_ids = [n["id"] for n in targets
                         if rank == "species" and n["found_species"] > 0]
    photos = (db.species_curation.get_life_list_best_photo_by_taxon(found_species_ids)
              if found_species_ids and view is None else (view or {}).get('photos', {}))

    names = catalog_names(db) if rank == "species" and cfg.get("bird_names") == "ebird" else {}
    items = []
    for n in targets:
        is_found = n["found_species"] > 0
        items.append({
            "id": n["id"], "name": n["name"], "common_name": names.get(n["id"], n["common_name"]),
            "rank": rank, "found": is_found,
            "found_species": n["found_species"],
            "total_species": n["total_species"],
            "order": order_label(n),
            "photo": (photos.get(n["id"])
                      if (rank == "species" and is_found) else None),
        })
    items.sort(key=lambda i: (not i["found"],
                              (i["common_name"] or i["name"]).lower()))
    return {
        "taxonomy_ready": True, "valid_root": True, "rank": rank,
        "root": {"id": root["id"], "name": root["name"],
                 "common_name": root.get("common_name"), "rank": root["rank"]},
        "found": sum(1 for i in items if i["found"]), "total": len(items),
        "items": items,
    }


def trip_scope(db: Database, visual: VisualScope, *, preparing: bool = False) -> JsonDict | None:
    """Combine the iNaturalist trip controls with the tab's exact Library selection.

    Classic reads are GETs. A POST read must carry a view, even for All photos.
    Only the server-compiled relation reaches the candidate query.
    """
    data = request.get_json(silent=True) if request.method == "POST" else None
    scoped = request.method == "POST" and (not preparing or isinstance(data, dict) and "library_source" in data)
    if request.args.get("trip") != "1":
        if scoped:
            raise ValueError("Choose an iNaturalist trip and photo view.")
        return None
    folder = request.args.get("folder_id", type=int)
    trip: JsonDict = {
        "folder_ids": db.folders.subtree_ids(folder) if folder else None,
        "date_from": request.args.get("date_from"),
        "date_to": request.args.get("date_to"),
        "location_id": request.args.get("location_id", type=int),
    }
    if scoped:
        source = data.get("library_source") if isinstance(data, dict) else None
        if not isinstance(source, dict):
            raise ValueError("Choose a photo view.")
        trip["relation"] = ResolvedView(db, source, visual).rel
    return trip


def create_life_list_blueprint(get_db: GetDb, json_error: JsonError, visual: VisualScope) -> Blueprint:
    """Build the life-list blueprint.

    ``highlights_payload.build_life_list_payload`` assembles the numbered
    species list with each species' curated photos; the export blueprint's
    website publishing builds the same payload.
    """
    blueprint = Blueprint("life_list", __name__)

    @blueprint.route("/api/life-list", methods=["GET", "POST"])
    def api_life_list() -> ResponseReturnValue:
        from publication import preparation_status

        db = get_db()
        try:
            trip = trip_scope(db, visual)
        except ValueError as exc:
            return json_error(str(exc))
        payload = build_life_list_payload(
            db, trip=trip, include_videos=True,
            preparation=preparation_status(db, current_app.config["THUMB_CACHE_DIR"]) if trip else None,
            photos_per_species=request.args.get("photos_per_species", 100, type=int),
        )
        add_ebird_names(payload["species"])
        return jsonify(payload)

    @blueprint.route("/api/life-list/species", methods=["GET", "POST"])
    def api_life_list_species() -> ResponseReturnValue:
        db = get_db()
        try:
            trip = trip_scope(db, visual)
        except ValueError as exc:
            return json_error(str(exc))
        species = (request.args.get("species") or "").strip()
        if not species:
            return json_error("species required")
        # Omission preserves legacy name-only loads; "none" selects the
        # unlinked identity rather than a linked homonym with the same name.
        taxon_arg = request.args.get("taxon_id")
        taxon_id = None
        if taxon_arg not in (None, "none"):
            try:
                taxon_id = int(taxon_arg)
            except ValueError:
                return json_error("taxon_id must be an integer or 'none'")
        offset = max(0, request.args.get("offset", 0, type=int))
        limit = max(1, min(request.args.get("limit", 100, type=int), 500))
        payload = build_life_list_payload(
            db,
            photos_per_species=limit,
            photo_offset=offset,
            species_filter=species,
            taxon_id=taxon_id,
            unlinked_only=taxon_arg == "none",
            trip=trip, include_videos=True,
        )
        if not payload["species"]:
            return json_error("species not found", 404)
        entry = payload["species"][0]
        return jsonify({
            "species": entry["species"],
            "photos": entry["photos"],
            "video_encounters": entry.get("video_encounters", []),
            "photo_count": entry["photo_count"],
            "loaded_count": entry["loaded_count"],
            "has_more": entry["has_more"],
        })

    def explorer_read(kind: str) -> ResponseReturnValue:
        db = get_db()
        root = request.args.get("root", type=int)
        genus = request.args.get("genus", type=int)
        with db.transaction():
            view = None
            if request.method == "POST":
                body = request.get_json(silent=True)
                source = body.get("library_source") if isinstance(body, dict) else None
                if not isinstance(source, dict):
                    return json_error("Choose a photo view.")
                try:
                    db.hold_read_snapshot()
                    rel = ResolvedView(db, source, visual).rel
                    view = library_life_list.explorer(db, rel, tree=kind == "tree")
                except ValueError as exc:
                    return json_error(str(exc))
            if kind == "tree":
                return jsonify(_build_explorer_payload(db, root_id=root, view=view))
            if kind == "rank":
                rank = request.args.get("rank", "family")
                return jsonify(_build_explorer_rank(db, rank, root_id=root, view=view))
            if not genus:
                return jsonify({"genus_id": None, "species": []})
            return jsonify(_build_explorer_species(db, genus, view=view))

    @blueprint.route("/api/life-list/explorer", methods=["GET", "POST"])
    def api_life_list_explorer() -> ResponseReturnValue:
        return explorer_read("tree")

    @blueprint.route("/api/life-list/explorer/species", methods=["GET", "POST"])
    def api_life_list_explorer_species() -> ResponseReturnValue:
        return explorer_read("species")

    @blueprint.route("/api/life-list/explorer/rank", methods=["GET", "POST"])
    def api_life_list_explorer_rank() -> ResponseReturnValue:
        return explorer_read("rank")

    @blueprint.route("/api/life-list/aba-checklist")
    def api_aba_checklist() -> ResponseReturnValue:
        return jsonify(aba_checklist.status())

    @blueprint.route("/api/life-list/aba-checklist/download", methods=["POST"])
    def api_aba_checklist_download() -> ResponseReturnValue:
        try:
            checklist = aba_checklist.download()
        except aba_checklist.ChecklistUnavailable as exc:
            return json_error(str(exc), 502)
        except aba_checklist.ChecklistError as exc:
            return json_error(f"Vireo could not read the file aba.org sent. {exc}", 502)
        return jsonify(checklist.status())

    @blueprint.route("/api/life-list/aba-checklist/import", methods=["POST"])
    def api_aba_checklist_import() -> ResponseReturnValue:
        upload = request.files.get("file")
        if upload is None:
            return json_error("Choose the ABA Checklist CSV, or the zip file it downloads in.")
        data = upload.read(aba_checklist.MAX_BYTES + 1)
        if len(data) > aba_checklist.MAX_BYTES:
            return json_error("That file is too large to be the ABA Checklist.", 413)
        try:
            checklist = aba_checklist.install(data, upload.filename or "a file you chose")
        except aba_checklist.ChecklistError as exc:
            return json_error(str(exc))
        return jsonify(checklist.status())

    _LIFE_LIST_EXPORT_FORMATS = {
        "json": "json",
        "csv": "csv",
        "txt": "txt",
        "text": "txt",
        "file": "files",
        "files": "files",
        "filenames": "files",
        "file-list": "files",
    }

    def _life_list_export_bool_arg(name: str, default: bool = False) -> bool:
        raw = request.args.get(name)
        if raw is None:
            return default
        return str(raw).strip().lower() in {"1", "true", "yes", "on"}

    def _strip_life_list_locations(payload: JsonDict) -> None:
        for entry in payload.get("species", []):
            entry["locations"] = []

    def _life_list_export_photos(entry: JsonDict, mode: str) -> list[JsonDict]:
        if mode == "all":
            return entry.get("photos") or []
        best = entry.get("best")
        return [best] if best else []

    _LIFE_LIST_SPECIES_CSV_COLUMNS = (
        "number",
        "species",
        "scientific_name",
        "common_name",
        "photo_count",
        "first_seen",
        "last_seen",
        "locations",
        "best_photo_id",
        "best_filename",
    )
    _LIFE_LIST_PHOTO_CSV_COLUMNS = (
        "number",
        "species",
        "scientific_name",
        "common_name",
        "photo_id",
        "filename",
        "timestamp",
        "is_life_list_photo",
        "quality_score",
        "locations",
    )

    def _life_list_export_response(body: str, mimetype: str, extension: str) -> Response:
        today = datetime.now(UTC).date().isoformat()
        resp = make_response(body)
        resp.headers["Content-Type"] = mimetype
        resp.headers["Content-Disposition"] = (
            f'attachment; filename="vireo-life-list-{today}.{extension}"'
        )
        return resp

    def _life_list_csv_cell(value: str | None) -> str:
        if value is None:
            return ""
        text = str(value)
        stripped = text.lstrip(" \t\r\n")
        if stripped[:1] in {"=", "+", "-", "@"}:
            return "'" + text
        return text

    def _life_list_species_csv(payload: JsonDict, fieldnames: Sequence[str] | None = None) -> str:
        out = io.StringIO()
        fieldnames = fieldnames or _LIFE_LIST_SPECIES_CSV_COLUMNS
        writer = csv.DictWriter(out, fieldnames=fieldnames, extrasaction="ignore")
        writer.writeheader()
        for entry in payload.get("species", []):
            best = entry.get("best") or {}
            writer.writerow({
                "number": entry.get("number") or "",
                "species": _life_list_csv_cell(entry.get("species")),
                "scientific_name": _life_list_csv_cell(entry.get("scientific_name")),
                "common_name": _life_list_csv_cell(entry.get("common_name")),
                "photo_count": entry.get("photo_count") or 0,
                "first_seen": _life_list_csv_cell(entry.get("first_seen")),
                "last_seen": _life_list_csv_cell(entry.get("last_seen")),
                "locations": _life_list_csv_cell(
                    "; ".join(entry.get("locations") or [])
                ),
                "best_photo_id": best.get("id") or "",
                "best_filename": _life_list_csv_cell(best.get("filename")),
            })
        return out.getvalue()

    def _life_list_photos_csv(payload: JsonDict, photo_mode: str, fieldnames: Sequence[str] | None = None) -> str:
        out = io.StringIO()
        fieldnames = fieldnames or _LIFE_LIST_PHOTO_CSV_COLUMNS
        writer = csv.DictWriter(out, fieldnames=fieldnames, extrasaction="ignore")
        writer.writeheader()
        for entry in payload.get("species", []):
            for photo in _life_list_export_photos(entry, photo_mode):
                writer.writerow({
                    "number": entry.get("number") or "",
                    "species": _life_list_csv_cell(entry.get("species")),
                    "scientific_name": _life_list_csv_cell(entry.get("scientific_name")),
                    "common_name": _life_list_csv_cell(entry.get("common_name")),
                    "photo_id": photo.get("id") or "",
                    "filename": _life_list_csv_cell(photo.get("filename")),
                    "timestamp": _life_list_csv_cell(photo.get("timestamp")),
                    "is_life_list_photo": "yes" if photo.get("is_life_list_photo") else "no",
                    "quality_score": photo.get("quality_score")
                    if photo.get("quality_score") is not None else "",
                    "locations": _life_list_csv_cell(
                        "; ".join(entry.get("locations") or [])
                    ),
                })
        return out.getvalue()

    def _life_list_text(payload: JsonDict) -> str:
        lines = []
        for entry in payload.get("species", []):
            name = entry.get("species") or ""
            sci = entry.get("scientific_name")
            if sci and sci != name:
                name = f"{name} ({sci})"
            parts = [
                f"#{entry.get('number') or ''} {name}".strip(),
                f"{entry.get('photo_count') or 0} photo"
                + ("" if entry.get("photo_count") == 1 else "s"),
            ]
            if entry.get("first_seen"):
                parts.append(f"first seen {entry['first_seen']}")
            if entry.get("last_seen") and entry.get("last_seen") != entry.get("first_seen"):
                parts.append(f"latest {entry['last_seen']}")
            if entry.get("locations"):
                parts.append("locations: " + "; ".join(entry["locations"]))
            lines.append(" - ".join(parts))
        return "\n".join(lines) + ("\n" if lines else "")

    def _life_list_file_list(payload: JsonDict, photo_mode: str) -> str:
        seen = set()
        lines = []
        for entry in payload.get("species", []):
            for photo in _life_list_export_photos(entry, photo_mode):
                photo_id = photo.get("id")
                if photo_id in seen:
                    continue
                seen.add(photo_id)
                filename = photo.get("filename")
                if not filename:
                    continue
                lines.append(filename)
        return "\n".join(lines) + ("\n" if lines else "")

    def export_columns(fmt: str, detail: str) -> list[str] | None:
        if "columns" not in request.args:
            return None
        if fmt != "csv":
            raise ValueError("columns is only supported for csv exports")
        available = _LIFE_LIST_PHOTO_CSV_COLUMNS if detail == "photos" else _LIFE_LIST_SPECIES_CSV_COLUMNS
        selected = {key.strip() for key in request.args.get("columns", "").split(",") if key.strip()}
        if not selected:
            raise ValueError("select at least one csv column")
        unknown = selected.difference(available)
        if unknown:
            raise ValueError("unknown csv columns: " + ", ".join(sorted(unknown)))
        return [key for key in available if key in selected]

    @blueprint.route("/api/life-list/export", methods=["GET", "POST"])
    def api_life_list_export() -> ResponseReturnValue:
        fmt = (request.args.get("format") or "json").strip().lower()
        fmt = _LIFE_LIST_EXPORT_FORMATS.get(fmt)
        if not fmt:
            return json_error("format must be json, csv, txt, or files")

        detail = (request.args.get("detail") or "species").strip().lower()
        if detail not in {"species", "photos"}:
            return json_error("detail must be species or photos")

        photo_mode = (request.args.get("photos") or "best").strip().lower()
        if photo_mode not in {"best", "all"}:
            return json_error("photos must be best or all")

        try:
            csv_columns = export_columns(fmt, detail)
        except ValueError as exc:
            return json_error(str(exc))

        db = get_db()
        selected_entries = None
        body = request.get_json(silent=True) if request.method == "POST" else None
        library = isinstance(body, dict) and "library_source" in body
        if request.method == "POST" and not library:
            entries = body.get("entries") if isinstance(body, dict) else None
            if not isinstance(entries, list) or not entries:
                return json_error("select at least one Life List entry")
            selected_entries = set()
            for entry in entries:
                if (not isinstance(entry, dict) or not isinstance(entry.get("species"), str)
                        or (entry.get("taxon_id") is not None and type(entry["taxon_id"]) is not int)):
                    return json_error("invalid Life List entry")
                selected_entries.add((entry["species"], entry.get("taxon_id")))

        uses_photo_scope = fmt == "files" or (fmt == "csv" and detail == "photos")
        payload_photos_per_species = (
            None if uses_photo_scope and photo_mode == "all"
            else request.args.get("photos_per_species", 12, type=int)
        )
        if isinstance(body, dict) and library:
            if not isinstance(body["library_source"], dict) or "entries" in body:
                return json_error("Choose a photo view.")
            try:
                with db.transaction():
                    db.hold_read_snapshot()
                    rel = ResolvedView(db, body["library_source"], visual).rel
                    payload = library_life_list.export(
                        db, rel, names=body.get("life_names", cfg.get("bird_names")),
                        all_photos=photo_mode == "all" and (uses_photo_scope or fmt == "json"),
                        include_locations=_life_list_export_bool_arg("include_locations"),
                    )
            except ValueError as exc:
                return json_error(str(exc))
        else:
            payload = build_life_list_payload(
                db,
                photos_per_species=payload_photos_per_species, include_videos=True,
                selected_entries=selected_entries,
            )
            names = request.args.get("life_names", cfg.get("bird_names"))
            if names not in ("common", "ebird"):
                return json_error("Unknown Life List names")
            if names == "ebird":
                # Resolve the selected entries by saved name and taxon before relabeling.
                add_ebird_names(payload["species"])
                for entry in payload["species"]:
                    if "ebird_common_name" in entry:
                        entry["species"] = entry["ebird_common_name"]
        if selected_entries is not None and len(payload["species"]) != len(selected_entries):
            return json_error("Life List changed. Refresh and try again.", 409)
        if not _life_list_export_bool_arg("include_locations"):
            _strip_life_list_locations(payload)

        if fmt == "json":
            body = json.dumps(payload, indent=2, ensure_ascii=False) + "\n"
            return _life_list_export_response(body, "application/json", "json")
        if fmt == "csv":
            body = (
                _life_list_photos_csv(payload, photo_mode, csv_columns)
                if detail == "photos"
                else _life_list_species_csv(payload, csv_columns)
            )
            return _life_list_export_response(body, "text/csv; charset=utf-8", "csv")
        if fmt == "files":
            return _life_list_export_response(
                _life_list_file_list(payload, photo_mode),
                "text/plain; charset=utf-8",
                "txt",
            )
        return _life_list_export_response(
            _life_list_text(payload),
            "text/plain; charset=utf-8",
            "txt",
        )

    return blueprint
