"""Project populated paths into selectable trees without redundant levels."""

from collections import defaultdict
from datetime import date
from sqlite3 import Row

from services.service_types import JsonDict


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
        if not day:
            nodes["none"] = _node("none", "Unknown date", None, row["total"])
            children[None].append("none")
            continue
        capture = date.fromisoformat(day)
        parent = None
        for key, label in ((day[:4], day[:4]), (day[:7], capture.strftime("%B %Y")),
                           (day, f"{capture:%B} {capture.day}, {capture.year}")):
            if key not in nodes:
                nodes[key] = _node(key, label, parent, 0)
                children[parent].append(key)
            nodes[key]["count"] += row["total"]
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
