"""Resolve each selection against one library."""

from __future__ import annotations

import json
import time
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any

import config as cfg
from ebird_names import catalog_names
from library_view import AXES, EXTRA_AXES, LibraryView, digest, positive
from metadata_search import has_metadata_rule
from photo_payload import attach_species
from repositories.collections import SnapshotMembers, normalize_browse_stack_config
from repositories.library_views import VIEW_RECOVERY_SECONDS
from services import library_highlights, library_life_list, library_videos
from services.library_sections import extra_rules, section_nodes
from services.navigation import date_navigation, place_navigation
from services.species_navigation import species_navigation
from services.visual_scope import inject_active_visual_model, validate_visual_arg, visual_search_model

if TYPE_CHECKING:
    from sqlite3 import Row

    from db import Database
    from repositories.library_views import Relation
    from services.service_types import JsonDict
    from services.visual_scope import VisualScope


def saved_reference(db: Database, body: JsonDict) -> JsonDict | None:
    if "saved_id" not in body:
        return None
    saved = db.library.saved(positive(body["saved_id"]))
    if saved["deleted"] is not None:
        _check_recovery_window(saved, time.time())
        raise ValueError("This view was deleted. Restore it under Library tools → Recently deleted.")
    if "revision" in body and positive(body["revision"]) != saved["revision"]:
        raise ValueError("This view changed. Refresh to open the latest version.")
    return saved


def _plain_rule(node: JsonDict) -> JsonDict:
    """Write a rule group with its mode spelled out, so an absent mode equals "all"."""
    if "rules" not in node:
        return node
    return {"mode": node.get("mode", "all"), "rules": [_plain_rule(child) for child in node["rules"]]}


def review_source(view: LibraryView, saved_id: int | None) -> str:
    """Identify the photos a fixed review set covers, so the same view can find its set again.

    Only what selects photos goes into the key, and each part is written one
    way. The catalog stamp is left out. An absent rule list, choice map, folder
    exclusion or visual search equals an empty one, and a group that keeps
    every rule equals the bare list of rules. A snapshot's members come from
    its saved id, so the id is part of the key.
    """
    data = view.data
    rules = data.get("rules") or []
    root = _plain_rule({"rules": rules} if isinstance(rules, list) else rules)
    choices = {
        axis: {key: value for key, value in choice.items() if key != "exclude" or value}
        for axis, choice in (data.get("choices") or {}).items()
    }
    scope = {
        "source": data["source"],
        "rules": root["rules"] if root.get("mode") == "all" else [root],
        "choices": choices,
        "visual": validate_visual_arg(data.get("visual")),
    }
    return digest(["review", scope, saved_id])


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
    collection = positive(body.get("collection_id"))
    row = db.collections.get(collection)
    token = body.get("review_token")
    # A review can span grants, including individual photos outside the old
    # workspace. Reopen its immutable membership inside the Library relation.
    if token is not None:
        if not row or not isinstance(token, str) or db.library.review_target(token) != (db.catalog_key, collection):
            raise ValueError("This review is no longer available.")
        raw["rules"] = [{"field": "photo_ids", "value": db.library.review_members(collection), "value_label": row["name"]}]
        return raw
    if not row or db.collections.needs_review_window(collection):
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


def _browse_rule(rule: JsonDict, catalog_key: int) -> JsonDict:
    if "rules" in rule:
        return {**rule, "rules": [_browse_rule(child, catalog_key) for child in rule["rules"]]}
    if rule.get("field") in (*AXES.values(), "direct_folder"):
        return {**rule, "workspace_id": catalog_key}
    return rule


def selection_metadata(db: Database, ids: list[int]) -> tuple[str, str, list[JsonDict], list[int], int]:
    """Count the whole selection, including wildlife exclusions and partial tag matches."""
    tags = db.photo_keywords.get_for_photos(ids)
    wildlife = db.photo_review.wildlife_excluded_states(ids)
    counts: dict[int, JsonDict] = {}
    unlocated = []
    for pid in ids:
        rows = tags.get(pid, [])
        if not any(row["type"] == "location" for row in rows):
            unlocated.append(pid)
        for row in rows:
            item = counts.setdefault(row["id"], dict(id=row["id"], name=row["name"], type=row["type"], count=0))
            item["count"] += 1
    # An exchange of tags or exclusions between photos changes the edit
    # targets even if all displayed counts stay the same.
    # Catalog marks remain valid across a disconnect. Keep every other
    # source identifier and the observed metadata in both revisions.
    identities, statuses = [], []
    for pid, folder, path, status, *details in db.library.preparation_sources(ids):
        identities.append((pid, folder, path, *details))
        statuses.append(status)
    mark_revision = digest([db.library.catalog(), identities, tags, wildlife])
    revision = digest([mark_revision, statuses])
    keywords = sorted(counts.values(), key=lambda k: (-k["count"], k["name"].casefold(), k["id"]))
    return revision, mark_revision, keywords, unlocated, sum(wildlife.values())


class VisualSetupRequired(ValueError):
    """The requested search needs an encoder or indexed photos."""


class ResolvedView:
    def __init__(self, db: Database, body: JsonDict, visual: VisualScope, skip: str = "") -> None:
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
        self.rules = inject_active_visual_model(db, [*self.view.rules(skip), *extra_rules(db, self.view, skip)])
        if self.saved and self.saved["snapshot"]:
            self.rules.append(SnapshotMembers(self.saved["id"]))
        # Ranking and paging add photo ids to ``rules``. Clips read the view's own.
        self.view_rules = [*self.rules]
        self.folder = self.view.folder(skip)
        self.rel = db.library.relation(self.rules, self.folder)
        self.model, self.visual_error = visual_search_model(db)
        self.coverage: JsonDict | None = None
        self.ranked: list[int] | None = None
        self.similarity: dict[int, float] | None = None
        clause = validate_visual_arg(data.get("visual"))
        if clause:
            if not self.model or self.visual_error:
                raise VisualSetupRequired("Set up visual search to find photos by description.")
            count = db.library.totals(self.rel, self.model["name"])["total"]
            if count:
                info, ids, self.similarity = visual.score(
                    clause, self.model, db.library.embeddings(self.rel, self.model["name"]), count
                )
                if info["status"] == "no_embeddings":
                    raise VisualSetupRequired(f"These photos have no visual search data for {self.model['name']}.")
                if ids is None:
                    raise ValueError("Visual search could not encode the description.")
                self.coverage = info
                self.ranked = ids
                self.rules.append({"field": "photo_ids", "value": ids})
                self.rel = db.library.relation(self.rules, self.folder)

    def prepare_page(self) -> None:
        """Share one metadata result across the summary, selection and page.

        Keep the original view for the response and for saving the search.
        """
        if has_metadata_rule(self.rules):
            self.rules = self.db.library.source().search_page_rules(
                self.rules, folder_id=self.folder, include_offline_folders=True,
            )
            self.rel = self.db.library.relation(self.rules, self.folder)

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
            "visual_search": self.visual_error is None,
            "view": self.view.data,
            "default_sort": self.view.default_sort(),
            "fingerprint": digest(self.view.data),
            "saved": {k: saved[k] for k in ("id", "name", "revision", "snapshot")} if saved else None,
        }

    def review(self) -> JsonDict | None:
        """The newest fixed review set made from the whole of this view."""
        source = review_source(self.view, self.saved["id"] if self.saved else None)
        return self.db.library.review_of(self.db.catalog_key, source)

    def inspector(self, selection: object) -> JsonDict:
        if not isinstance(selection, list) or not selection:
            raise ValueError("Select photos to inspect.")
        ids = list(dict.fromkeys(positive(pid) for pid in selection))
        self.browse_rules(ids)
        db = self.db
        targets = db.library.selection_targets(ids)
        db.library.attach_rejection_status(targets)
        labels = db.photo_labels.get_for_photos(ids)
        revision, mark_revision, keywords, unlocated, excluded = selection_metadata(db, ids)
        places = [tag for tag in keywords if tag["type"] == "location"]
        if places:
            points = db.library.place_points([tag["id"] for tag in places])
            for tag in places:
                tag.update(points.get(tag["id"], {}))
        anchor = db.library.photo_point(ids[0]) if len(ids) > 1 and unlocated else None
        return dict(
            anchor_gps=anchor,
            anchor_name=db.library.details(self.rel, ids[0])["filename"] if anchor else None,
            count=len(ids), editable=db.library.editable_targets(targets),
            photo=db.library.details(self.rel, ids[0]) if len(ids) == 1 else None,
            gps=db.library.photo_point(ids[0]) if len(ids) == 1 else None,
            ratings=sorted({row["rating"] or 0 for row in targets}),
            flags=sorted({row["flag"] or "none" for row in targets}),
            rejection_statuses=sorted({row["rejection_status"] for row in targets if row["flag"] == "rejected"}),
            colors=sorted({labels.get(pid, "") for pid in ids}),
            keywords=keywords, unlocated=len(unlocated), wildlife_excluded=excluded,
            revision=revision, mark_revision=mark_revision,
        )

    def browse_rules(self, selection: object) -> list[JsonDict]:
        """Resolve the view as Browse rules without saving a collection."""
        if selection is not None:
            if not isinstance(selection, list) or not selection:
                raise ValueError("Select at least one photo")
            ids = list(dict.fromkeys(positive(pid) for pid in selection))
            rule = {"field": "photo_ids", "op": "in", "value": ids, "value_label": "Library selection"}
            rel = self.db.library.relation([*self.rules, rule], self.folder)
            if len(self.db.library.identities(rel)) != len(ids):
                raise ValueError("Some photos left this view. Select them again.")
            return [rule]
        if self.saved and self.saved["snapshot"]:
            # SnapshotMembers is an internal predicate, never a client rule.
            return [{"field": "photo_ids", "op": "in", "value": self.db.library.identities(self.rel),
                     "value_label": self.saved["name"]}]
        rules = [*self.rules]
        if self.folder is not None:
            rules.append(dict(field="direct_folder", op="under", value=self.folder))
        return [_browse_rule(rule, self.db.catalog_key) for rule in rules]

    def _order(self, body: JsonDict) -> str:
        sort = body.get("sort", "date_desc")
        if sort == "auto":
            sort = self.view.default_sort()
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
        return f"{group}:{sort}" if group else sort

    def _visual_cards(self, body: JsonDict) -> list[tuple[int, list[int]]]:
        """Keep similarity order within each group, including offline singles."""
        ids = self.ranked or []
        repo = self.db.library.source()
        if body.get("stacks") is True:
            statuses = self.db.photos.get_folder_statuses(ids)
            items = repo.collapse_browse_stack_photo_ids(
                ids, standalone_ids=[pid for pid in ids if statuses.get(pid) not in ("ok", "partial")],
                stack_config=normalize_browse_stack_config(self.db.effective_config()),
            )
            cards = [(item["cover_id"], item["member_ids"]) for item in items]
        else:
            cards = [(pid, []) for pid in ids]
        if body.get("group"):
            labels = repo.group_labels(body["group"], ids)
            cards.sort(key=lambda card: labels[card[0]])
        return cards

    def _visual_page(self, body: JsonDict, page: int, size: int) -> JsonDict:
        cards = self._visual_cards(body)
        if "anchor" in body:
            anchor = positive(body["anchor"])
            for index, (cover, members) in enumerate(cards):
                if anchor == cover or anchor in members:
                    page = index // size + 1
                    break
        batch = cards[(page - 1) * size:page * size]
        photos = []
        if batch:
            # Only hydrate the already scoped covers on this page. SQL sorting
            # would discard the ranking produced by the visual model.
            rule = {"field": "photo_ids", "value": [cover for cover, _ in batch]}
            rows = self.db.library.page([rule], None, self._order(body), 1, size, False)["photos"]
            by_id = {row["id"]: row for row in rows}
            photos = [{**by_id[cover], "members": members} for cover, members in batch]
            if self.similarity:
                for photo in photos:
                    photo["similarity"] = self.similarity.get(photo["id"])
        return {"photos": photos, "page": page, "card_total": len(cards)}

    def ordered_ids(self, body: JsonDict) -> list[int]:
        repo = self.db.library.source()
        order = self._order(body)
        covers_only = body.get("covers_only") is True
        if self.ranked is not None:
            if covers_only:
                return [cover for cover, _ in self._visual_cards(body)]
            return [pid for cover, members in self._visual_cards(body)
                    for pid in (cover, *(m for m in members if m != cover))]
        if body.get("stacks") is True:
            return repo._stacked_photo_ids(
                self.rules, sort=order, folder_id=self.folder, include_offline_folders=True,
                stack_config=normalize_browse_stack_config(self.db.effective_config()), covers_only=covers_only,
            )
        return repo.query_photo_ids(self.rules, sort=order, folder_id=self.folder, include_offline_folders=True)

    def page(self, body: JsonDict) -> JsonDict:
        order = self._order(body)
        page = positive(body.get("page", 1))
        size = positive(body.get("size", 80))
        if size > 250 or page > 10000000:
            raise ValueError("Invalid page")
        tool = body.get("tool", "browse")
        repo = self.db.library
        if tool == "map":
            mapped = repo.points(self.rel, page=page)
            # Hydrate only the displayed batch. Species names match the Browse
            # cards even when the photographer hides species on thumbnails.
            attach_species(self.db, mapped["points"])
            return mapped
        if tool == "dashboard":
            return repo.dashboard(self.rel)
        if tool == "life-list":
            return library_life_list.page(self.db, self.rel, body, size, page)
        if tool in ("highlights", "keywords"):
            term = str(body.get("term", ""))[:120]
            names = cfg.get("bird_names") if tool == "highlights" else "common"
            aliases = catalog_names(self.db) if tool == "highlights" and (term or names == "ebird") else {}
            result = repo.summary_groups(self.rel, tool, size, (page - 1) * size, term, names=names, aliases=aliases)
            if names == "ebird":
                for row in result["groups"]:
                    row["label"] = aliases.get(row["taxon_id"], row["label"])
            if tool == "highlights":
                library_highlights.apply_covers(self.db, self.rel, result["groups"])
            return result
        if tool not in ("browse", "review", "cull", "process", "export"):
            raise ValueError("Unknown tool")
        result = self._photo_page(body, order, page, size)
        if tool == "browse" and body.get("videos") is True:
            result["videos"] = library_videos.in_view(self)
        return result

    def _photo_page(self, body: JsonDict, order: str, page: int, size: int) -> JsonDict:
        if self.ranked is not None:
            return self._visual_page(body, page, size)
        return self.db.library.page(
            self.rules,
            self.folder,
            order,
            page,
            size,
            body.get("stacks") is True,
            positive(body["anchor"]) if "anchor" in body else None,
            stack_config=normalize_browse_stack_config(self.db.effective_config()) if body.get("stacks") is True else None,
        )

    def navigation(self, section: str) -> JsonDict:
        if section in EXTRA_AXES:
            return {"nodes": section_nodes(self.db, self.rel, section)}
        if section == "folders":
            return {"folders": self.db.library.folders(self.rel)}
        if section not in AXES:
            raise ValueError("Unknown section")
        if section == "species":
            return species_navigation([dict(row) for row in self._navigation_rows(section)], catalog_names(self.db))
        build = {"places": place_navigation, "dates": date_navigation}[section]
        return build(self._navigation_rows(section))

    def _navigation_rows(self, section: str) -> list[Row]:
        return self.db.library.source().navigation_counts(
            section,
            SimpleNamespace(
                rules=self.rules,
                collection_id=None,
                folder_id=self.folder,
                include_offline=True,
            ),
        )

    def calendar(self) -> JsonDict:
        rows = [row for row in self._navigation_rows("dates") if row["day"]]
        return {
            "days": {row["day"]: row["total"] for row in rows},
            "audits": {row["day"]: {"audited": row["audited"], "last_audit": row["last_audit"]}
                       for row in rows},
        }


def _name(value: Any) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError("Enter a name")
    if len(value) > 120:
        raise ValueError("Enter a name up to 120 characters")
    return value.strip()


def _check_recovery_window(row: JsonDict, now: float) -> None:
    if row["deleted"] is None:
        raise ValueError("This view is already in Saved views.")
    if row["deleted"] <= now - VIEW_RECOVERY_SECONDS:
        raise ValueError("The 30-day recovery period for this view has ended.")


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
        _check_recovery_window(row, now)
        row["deleted"] = None
    elif row["deleted"] is not None:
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
