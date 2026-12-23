"""Resolve each selection against one library."""

from __future__ import annotations

import json
import time
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any

from library_view import AXES, EXTRA_AXES, LibraryView, digest, positive
from repositories.collections import SnapshotMembers
from services import library_highlights
from services.library_sections import extra_rules, section_nodes
from services.navigation import date_navigation, place_navigation
from services.species_navigation import species_navigation
from services.visual_scope import inject_active_visual_model, validate_visual_arg

if TYPE_CHECKING:
    from db import Database
    from repositories.library_views import Relation
    from services.service_types import JsonDict
    from services.visual_scope import VisualScope


def saved_reference(db: Database, body: JsonDict) -> JsonDict | None:
    if "saved_id" not in body:
        return None
    saved = db.library.saved(positive(body["saved_id"]))
    if saved["deleted"]:
        raise ValueError("This view was deleted. Restore it from Saved views.")
    if "revision" in body and positive(body["revision"]) != saved["revision"]:
        raise ValueError("This view changed. Refresh to open the latest version.")
    return saved


def _view_rules(node: Any, catalog_key: int) -> Any:
    """Copy collection rules, dropping this catalog's key from navigation rules.

    Collection queries require navigation rules to carry the catalog key, while
    views carry no source ID. Keys from another catalog are kept so the view
    validator still rejects them.
    """
    if isinstance(node, list):
        return [_view_rules(child, catalog_key) for child in node]
    if not isinstance(node, dict):
        return node
    copy = {k: _view_rules(v, catalog_key) for k, v in node.items()}
    workspace_id = copy.get("workspace_id")
    if (
        copy.get("field") in (*AXES.values(), "direct_folder")
        and type(workspace_id) is int
        and workspace_id == catalog_key
    ):
        copy["workspace_id"] = None
    return copy


def from_collection(db: Database, body: JsonDict) -> JsonDict:
    """Copy the existing collection expression."""
    if not isinstance(body.get("view"), dict):
        raise ValueError("Choose a photo view")
    raw = dict(body["view"])
    row = db.collections.get(positive(body.get("collection_id")))
    if not row or db.collections.needs_review_window(body["collection_id"]):
        raise ValueError("This collection is unavailable here. Check Library tools → Reopen review.")
    base = _view_rules(json.loads(row["rules"]), db.catalog_key)
    if raw.get("rules"):
        existing = raw["rules"]
        groups = [{"mode": "all", "rules": r} if isinstance(r, list) else r for r in (base, existing)]
        raw["rules"] = groups
    else:
        raw["rules"] = base
    if row["visual_json"]:
        visual = json.loads(row["visual_json"])
        if raw.get("visual") and visual != raw["visual"]:
            raise ValueError("Save one visual search at a time")
        raw["visual"] = visual
    return raw


class ResolvedView:
    def __init__(self, db: Database, body: JsonDict, visual: VisualScope, skip: str = "") -> None:
        from models import get_active_model

        self.db = db
        if body.get("catalog", db.library.catalog()) != db.library.catalog():
            raise ValueError("The catalog changed")
        self.saved = saved_reference(db, body)
        raw = body.get("view")
        if raw is None and self.saved:
            raw = json.loads(self.saved["definition"])
        if "collection_id" in body:
            raw = from_collection(db, body)
        self.view = LibraryView.parse(raw)
        data = self.view.data
        if self.saved and data["source"] != json.loads(self.saved["definition"])["source"]:
            raise ValueError("Reset the saved view before changing its source")
        if data.get("catalog", db.library.catalog()) != db.library.catalog():
            raise ValueError("This selection belongs to another catalog")
        self.name = "Entire library"
        if data["source"]["kind"] == "imported":
            key = data["source"]["id"]
            name = next((r["name"] for r in db.library.origins() if r["id"] == key), None)
            if not name:
                raise ValueError("The original source is unavailable")
            self.name = name
        self.rules = inject_active_visual_model([*self.view.rules(skip), *extra_rules(db, self.view, skip)])
        if self.saved and self.saved["snapshot"]:
            self.rules.append(SnapshotMembers(self.saved["id"]))
        self.folder = self.view.folder(skip)
        self.rel = db.library.relation(self.rules, self.folder)
        self.model = get_active_model()
        self.coverage: JsonDict | None = None
        clause = validate_visual_arg(data.get("visual"))
        if clause:
            if not self.model or self.model.get("model_type") == "timm":
                raise ValueError("Choose an active visual search model to use this view")
            count = db.library.totals(self.rel, self.model["name"])["total"]
            if count:
                info, ids, _ = visual.score(
                    clause, self.model, db.library.embeddings(self.rel, self.model["name"]), count
                )
                if ids is None:
                    raise ValueError("Visual search could not resolve this view. Check index coverage.")
                self.coverage = info
                self.rules.append({"field": "photo_ids", "value": ids})
                self.rel = db.library.relation(self.rules, self.folder)

    def summary(self) -> JsonDict:
        totals = self.db.library.totals(self.rel, self.model["name"] if self.model else None)
        saved = self.saved
        return {
            **totals,
            "offline": totals["total"] - totals["available"],
            "source": self.name,
            "latest_import": self.db.library.latest_import(),
            "coverage": self.coverage,
            "model": self.model["name"] if self.model else None,
            "view": self.view.data,
            "fingerprint": digest(self.view.data),
            "saved": {k: saved[k] for k in ("id", "name", "revision", "snapshot")} if saved else None,
        }

    def page(self, body: JsonDict) -> JsonDict:
        sort = body.get("sort", "date_desc")
        group = body.get("group", "")
        # Prediction scores use the catalog's detector settings, so every view can sort by them.
        orders = ("date_desc", "date", "rating", "quality", "name", "name_desc", "sharpness", "sharpness_asc",
                  "prediction_confidence", "prediction_confidence_asc")
        if sort not in orders or group not in (
            "",
            "day",
            "place",
            "species",
            "folder",
        ):
            raise ValueError("Unknown ordering")
        page = positive(body.get("page", 1))
        size = positive(body.get("size", 80))
        if size > 250 or page > 10000000:
            raise ValueError("Invalid page")
        tool = body.get("tool", "browse")
        repo = self.db.library
        if tool == "map":
            return repo.points(self.rel)
        if tool == "dashboard":
            return repo.dashboard(self.rel)
        if tool in ("life-list", "highlights", "keywords"):
            result = repo.summary_groups(self.rel, tool, size, (page - 1) * size, str(body.get("term", ""))[:120])
            if tool in ("highlights", "life-list"):
                library_highlights.apply_covers(self.db, self.rel, result["groups"])
            return result
        if tool not in ("browse", "review", "cull", "process", "export"):
            raise ValueError("Unknown tool")
        return repo.page(
            self.rules,
            self.folder,
            f"{group}:{sort}" if group else sort,
            page,
            size,
            body.get("stacks") is True,
            positive(body["anchor"]) if "anchor" in body else None,
        )

    def navigation(self, section: str) -> JsonDict:
        if section in EXTRA_AXES:
            return {"nodes": section_nodes(self.db, self.rel, section)}
        if section == "folders":
            return {"folders": self.db.library.folders(self.rel)}
        if section not in AXES:
            raise ValueError("Unknown section")
        rows = self.db.library.source().navigation_counts(
            section,
            SimpleNamespace(
                rules=self.rules,
                collection_id=None,
                folder_id=self.folder,
                include_offline=True,
            ),
        )
        build = {"species": species_navigation, "places": place_navigation, "dates": date_navigation}[section]
        return build(rows)


def _name(value: Any) -> str:
    if not isinstance(value, str) or not value.strip() or len(value) > 120:
        raise ValueError("Enter a name up to 120 characters")
    return value.strip()


def edit_saved(db: Database, body: JsonDict, visual: VisualScope) -> JsonDict:
    repo = db.library
    action = body.get("action")
    now = time.time()
    if body.get("catalog") != repo.catalog():
        raise ValueError("The catalog changed")
    if action in ("create", "duplicate", "snapshot"):
        resolved = ResolvedView(db, body, visual)
        fixed = action == "snapshot" or (resolved.saved and resolved.saved["snapshot"])
        snapshot: Relation | None = resolved.rel if fixed else None
        definition = resolved.view.definition
        if fixed:
            definition = LibraryView.parse({"version": 1, "source": resolved.view.data["source"]}).definition
        return repo.create(_name(body.get("name")), definition, now, snapshot)
    row = repo.saved(positive(body.get("saved_id")))
    if action == "restore":
        row["deleted"] = None
    elif row["deleted"]:
        raise ValueError("Restore this view before editing it")
    elif action == "delete":
        row["deleted"] = now
    elif action == "rename":
        row["name"] = _name(body.get("name"))
    elif action == "group":
        row["group_name"] = _name(body.get("name")) if body.get("name") else None
    elif action == "pin":
        row["pin_order"] = None if row["pin_order"] else repo.next_pin()
    elif action == "update" and not row["snapshot"] and "view" in body:
        row["definition"] = ResolvedView(db, body, visual).view.definition
    else:
        raise ValueError("Unknown view operation")
    return repo.update(row, positive(body.get("revision")), now)
