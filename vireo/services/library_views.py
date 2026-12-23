"""Resolve explicit photo sources without activating or mutating a workspace."""

from __future__ import annotations

import json
import time
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any

from library_view import AXES, EXTRA_AXES, LibraryView, digest, positive
from repositories.collections import SnapshotMembers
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


def from_workspace(db: Database, body: JsonDict) -> JsonDict:
    """Copy an existing collection's expression, never its mutable workspace handle."""
    ws = positive(body.get("workspace"))
    if ws != db.require_workspace_id():
        raise ValueError("The active workspace changed")
    if not isinstance(body.get("view"), dict):
        raise ValueError("Choose a workspace source")
    raw = dict(body["view"])
    if raw.get("source") != {"kind": "workspace", "id": ws}:
        raise ValueError("Wrong workspace")
    row = db.collections.get(positive(body.get("collection_id")))
    if not row:
        raise ValueError("This collection is unavailable")
    base = json.loads(row["rules"])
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
            raw = from_workspace(db, body)
        self.view = LibraryView.parse(raw)
        data = self.view.data
        if self.saved and data["source"] != json.loads(self.saved["definition"])["source"]:
            raise ValueError("Reset the saved view before changing its source")
        if data.get("catalog", db.library.catalog()) != db.library.catalog():
            raise ValueError("This selection belongs to another catalog")
        self.ws = self.view.workspace
        self.name = "Entire library"
        if self.ws is not None:
            owner = db.workspaces.get(self.ws)
            if not owner:
                raise ValueError("This workspace is unavailable")
            self.name = owner["name"]
        self.rules = inject_active_visual_model([*self.view.rules(skip), *extra_rules(db, self.view, skip)])
        if self.saved and self.saved["snapshot"]:
            self.rules.append(SnapshotMembers(self.saved["id"]))
        self.folder = self.view.folder(skip)
        self.rel = db.library.relation(self.ws, self.rules, self.folder)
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
                self.rel = db.library.relation(self.ws, self.rules, self.folder)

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
        orders = ("date_desc", "date", "rating", "quality", "name", "name_desc", "sharpness", "sharpness_asc")
        # Prediction scores depend on the source workspace's detector settings.
        if self.ws is not None:
            orders += ("prediction_confidence", "prediction_confidence_asc")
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
        if tool == "compare":
            if "against" in body:
                workspace = positive(body["against"])
                if not self.db.workspaces.get(workspace):
                    raise ValueError("Workspace unavailable")
                return repo.examples(self.rel, workspace)
            return repo.compare(self.rel)
        if tool == "highlights" and self.ws is not None:
            return self.workspace_highlights(size, (page - 1) * size)
        if tool in ("life-list", "highlights", "keywords"):
            return repo.summary_groups(self.rel, tool, size, (page - 1) * size, str(body.get("term", ""))[:120])
        if tool not in ("browse", "review", "cull", "process", "export"):
            raise ValueError("Unknown tool")
        return repo.page(
            self.ws,
            self.rules,
            self.folder,
            f"{group}:{sort}" if group else sort,
            page,
            size,
            body.get("stacks") is True,
            positive(body["anchor"]) if "anchor" in body else None,
        )

    def workspace_highlights(self, size: int, offset: int) -> JsonDict:
        """Use the existing scorer, comparisons and subject policy only in their named workspace."""
        from highlights_payload import HighlightsQuery, ranked_highlights

        query = HighlightsQuery(
            scope="folder" if self.folder else "workspace",
            folder_id=self.folder,
            rules=self.rules or None,
        )
        # This changes only this request connection's query context. No
        # activation, stored preference or other window changes with it.
        active = self.db.active_workspace_id
        try:
            self.db.set_active_workspace(self.ws)
            ranking = ranked_highlights(self.db, query, include_score_parts=False)
        finally:
            self.db.set_active_workspace(active)
        sections = [bucket for bucket in ranking["buckets"] if bucket["photos"]]
        groups = []
        for bucket in sections[offset : offset + size]:
            top = bucket["photos"][0]
            groups.append(
                dict(
                    id=top["id"],
                    label=bucket["species"],
                    total=bucket["photo_count"],
                    timestamp=top.get("timestamp"),
                    confirmed=bucket["is_accepted"],
                    contenders=[p["id"] for p in bucket["photos"][:8]],
                )
            )
        return dict(groups=groups, card_total=len(sections), eligible=ranking["meta"]["eligible"])

    def navigation(self, section: str) -> JsonDict:
        if section in EXTRA_AXES:
            return {"nodes": section_nodes(self.db, self.ws, self.rel, section)}
        if section == "folders":
            return {"folders": self.db.library.folders(self.rel, self.ws)}
        if section not in AXES:
            raise ValueError("Unknown section")
        rows = self.db.library.source(self.ws).navigation_counts(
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
