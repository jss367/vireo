"""Build compact navigation from the populated part of the taxonomy."""

import json
from collections import Counter, defaultdict

from services.service_types import JsonDict

_RANKS = {"class", "order", "family", "genus", "species"}


def _parent(row: JsonDict, by_id: dict[int, JsonDict]) -> str | None:
    """Keep missing or cyclic lineages usable, without inventing relationships."""
    seen = {row["taxon_id"]}
    parent = None
    while ancestor := by_id.get(row["parent_id"]):
        if ancestor["taxon_id"] in seen:
            return None
        seen.add(ancestor["taxon_id"])
        if parent is None and (ancestor["rank"] in _RANKS or ancestor["direct"]):
            parent = ancestor["identity"]
        row = ancestor
    return parent


def _node(row: JsonDict, parent: str | None) -> JsonDict:
    aliases = sorted(json.loads(row["aliases"]), key=str.casefold)
    label = row["common_name"] or row["name"] or next(iter(aliases), row["identity"])
    rank = row["rank"] or "unmatched"
    op = "under" if row["below"] or (row["rank"] and rank != "species") else "exact"
    if row["identity"] == "none":
        label, rank, op = "No identification", "", "unassigned"
    return dict(id=row["identity"], label=label, rank=rank, scientific=row["name"],
                aliases=aliases, parent=parent, count=row["total"], op=op)


def _compact(nodes: dict[str, JsonDict], children: dict[str | None, list[str]]) -> None:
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
        visit(root, None, len(children[None]) == 1)


def species_navigation(rows: list[JsonDict]) -> JsonDict:
    by_id = {row["taxon_id"]: row for row in rows if row["taxon_id"] is not None}
    nodes = {}
    children = defaultdict(list)
    total = 0
    for row in rows:
        key = row["identity"]
        if key == "total":
            total = row["total"]
            continue
        if not row["total"] or (key != "none" and not row["direct"] and row["rank"] not in _RANKS):
            continue
        parent = _parent(row, by_id)
        node = nodes[key] = _node(row, parent)
        children[parent].append(key)
        if row["below"] and row["direct"]:
            count = row["total"] - row["below"]
            if count:
                child = key + ":only"
                nodes[child] = dict(node, id=child, parent=key, op="only", count=count,
                                    label=f"Identified to {node['rank']} only")
                children[key].append(child)
    labels = Counter(n["label"].casefold() for n in nodes.values())
    names = Counter((n["label"].casefold(), n["scientific"]) for n in nodes.values())
    for n in nodes.values():
        if n["op"] != "only" and labels[n["label"].casefold()] > 1:
            unique = names[n["label"].casefold(), n["scientific"]] == 1
            n["label"] += " · " + (n["scientific"] if unique and n["scientific"] else n["id"])
    _compact(nodes, children)
    return {"nodes": list(nodes.values()), "total": total}
