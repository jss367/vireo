"""Project populated paths into selectable trees without redundant levels."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Callable
from datetime import date
from pathlib import Path
from sqlite3 import Row
from typing import TYPE_CHECKING, Any

import config as cfg
from library_view import digest
from services.service_types import JsonDict

if TYPE_CHECKING:
    from db import Database
    from repositories.catalog_read_cache import CatalogReadCache


def _catalog_rules(node: Any) -> bool:
    """Only reuse predicates determined entirely by a catalog snapshot."""
    if isinstance(node, list):
        return all(_catalog_rules(child) for child in node)
    if not isinstance(node, dict):
        return False
    if "field" not in node:
        return _catalog_rules(node.get("rules"))
    return node.get("field") in (
        "species_branch", "taxon", "place_branch", "direct_folder", "capture_period", "photo_ids",
        "rating", "flag", "camera_model", "camera_make", "lens", "has_gps", "has_location_keyword",
    ) or (node.get("field") == "timestamp" and node.get("op") not in ("recent", "recent_days"))


def read_navigation(
    db: Database, cache: CatalogReadCache | None, section: str, source: str, scope: JsonDict,
    compute: Callable[[], JsonDict],
) -> JsonDict:
    """Bracket a new read snapshot with the observer's commit checks.

    A collection reference can hide a clock-dependent or visual rule. Don't
    share results from those or from a caller's private transaction.
    """
    def read() -> JsonDict:
        with db.transaction(join=True):
            db.hold_read_snapshot()
            return compute()

    view = scope.get("view", scope)
    if (cache is None or db.in_transaction or db._db_path == ":memory:" or scope.get("collection_id") is not None
            or "visual" in view or not _catalog_rules(view.get("rules") or [])):
        return read()
    key = ("navigation", source, section, digest(scope), cfg.get("bird_names") if section == "species" else None)
    return cache.read(Path(db._db_path), key, read)


def compact(nodes: dict[str, JsonDict], children: dict[str | None, list[str]],
            *, skip_shared_root: bool = False) -> None:
    """Keep hidden parents selectable by identity through search and lineage."""
    def visit(key: str, visible_parent: str | None, at_root: bool) -> int:
        node = nodes[key]
        branches = children[key]
        visible = len(branches) != 1
        if (at_root and branches
                and not any(nodes[k]["op"] == "only" for k in branches)):
            # When the whole view is one family/genus, start at its choices.
            visible = False
        node["visible"] = visible
        node["tree_parent"] = visible_parent
        next_parent = key if visible else visible_parent
        skip_root = at_root and len(branches) == 1
        node["leaves"] = sum(visit(k, next_parent, skip_root) for k in branches) or 1
        return node["leaves"]

    for root in children[None]:
        visit(root, None, len(children[None]) == 1 and skip_shared_root)


def _node(key: str, label: str, parent: str | None, count: int) -> JsonDict:
    return dict(id=key, label=label, parent=parent, count=count, aliases=[key], rank="",
                scientific=None, op="unassigned" if key == "none" else "under")


def date_navigation(rows: list[Row]) -> JsonDict:
    nodes: dict[str, JsonDict] = {}
    children = defaultdict(list)
    total = 0
    for row in rows:
        total += row["total"]
        day = row["day"]
        periods = (("none", "Unknown date"),)
        if day:
            capture = date.fromisoformat(day)
            periods = ((day[:4], day[:4]), (day[:7], capture.strftime("%B %Y")),
                       (day, f"{capture:%B} {capture.day}, {capture.year}"))
        parent = None
        for key, label in periods:
            if key not in nodes:
                nodes[key] = _node(key, label, parent, 0)
                nodes[key].update(audited=0, last_audit=None)
                children[parent].append(key)
            node = nodes[key]
            node["count"] += row["total"]
            node["audited"] += row["audited"]
            if row["last_audit"] and row["last_audit"] > (node["last_audit"] or ""):
                node["last_audit"] = row["last_audit"]
            parent = key
    compact(nodes, children)
    return {"nodes": list(nodes.values()), "total": total}


def place_navigation(rows: list[Row]) -> JsonDict:
    nodes: dict[str, JsonDict] = {}
    children = defaultdict(list)
    total = 0
    parents = {r["identity"]: r["parent"] for r in rows}
    for row in rows:
        key = row["identity"]
        if key == "total":
            total = row["total"]
            continue
        if not row["total"]:
            continue
        parent = row["parent"]
        path = []
        seen = {key}
        ancestor = parent
        while ancestor:
            if ancestor in seen:
                parent = None
                path = []
                break
            seen.add(ancestor)
            path.append(ancestor)
            ancestor = parents.get(ancestor)
        node = nodes[key] = _node(key, row["name"] or key, parent, row["total"])
        node["path"] = path[::-1]
        children[parent].append(key)
        node["direct"] = row["total"] - row["below"]
        if 0 < node["direct"] < row["total"]:
            child = key + ":only"
            nodes[child] = dict(node, id=child, parent=key, op="only", aliases=[node["label"]],
                                label="At this place only", count=node["direct"])
            children[key].append(child)
    for node in nodes.values():
        path_names = [nodes[k]["label"] for k in node.pop("path")]
        node["context"] = " › ".join(path_names)
        node["aliases"].extend(path_names)
    compact(nodes, children)
    return {"nodes": list(nodes.values()), "total": total}
