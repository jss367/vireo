"""Represent equipment, recorded imports and optional date-based trip suggestions."""

from __future__ import annotations

import json
from collections import defaultdict
from datetime import date
from typing import TYPE_CHECKING

from library_view import EXTRA_AXES, LibraryView, canonical, positive
from services.navigation import compact

if TYPE_CHECKING:
    from db import Database
    from repositories.library_views import Relation
    from services.service_types import JsonDict


def extra_rules(db: Database, view: LibraryView, skip: str) -> list[JsonDict]:
    rules = []
    for axis, choice in view.data.get("choices", {}).items():
        if axis == skip or axis not in EXTRA_AXES:
            continue
        values = json.loads(choice["id"])
        if not isinstance(values, list) or choice["op"] != "exact":
            raise ValueError("Invalid selection")
        if axis == "imports":
            if len(values) != 2 or not isinstance(values[1], str):
                raise ValueError("Invalid import")
            ident, stamp = values
            if ident is None:
                if len(stamp) not in (4, 7):
                    raise ValueError("Invalid import period")
                date.fromisoformat(stamp + ("-01" if len(stamp) == 7 else "-01-01"))
            else:
                positive(ident)
            rows = db.library.imports(view.workspace, key=(ident, stamp))
            if not rows and ident is not None:
                raise ValueError("This recorded import is unavailable")
            rules.append({"field": "photo_ids", "value": [r[0] for r in rows]})
        elif axis == "trips":
            if len(values) != 2 or not all(
                isinstance(v, str) and date.fromisoformat(v).isoformat() == v for v in values
            ):
                raise ValueError("Invalid trip dates")
            rules.append({"field": "timestamp", "op": "between", "value": values})
        else:
            if len(values) != 2 or not any(values) or not all(isinstance(v, str) for v in values):
                raise ValueError("Invalid equipment")
            make, model = values
            if axis == "lenses" and make:
                raise ValueError("Invalid lens")
            if make:
                rules.append({"field": "camera_make", "op": "is", "value": make})
            elif axis == "cameras":
                rules.append({"field": "camera_make", "op": "missing"})
            if model:
                rules.append({"field": "lens" if axis == "lenses" else "camera_model", "op": "is", "value": model})
    return rules


def _equipment(db: Database, rel: Relation, section: str) -> list[JsonDict]:
    nodes: dict[str, JsonDict] = {}
    children = defaultdict(list)
    for row in db.library.equipment(rel, section):
        maker, model = row["maker"] or "", row["model"] or ""
        parent = None
        if maker:
            parent = canonical([maker, ""])
            if parent not in nodes:
                nodes[parent] = dict(id=parent, parent=None, op="exact", label=maker, count=0)
                children[None].append(parent)
            nodes[parent]["count"] += row["total"]
        if model:
            key = canonical([maker, model])
            children[parent].append(key)
            nodes[key] = dict(id=key, parent=parent, label=model, op="exact", context=maker, count=row["total"])
    compact(nodes, children)
    return list(nodes.values())


def section_nodes(db: Database, workspace: int | None, rel: Relation, section: str) -> list[JsonDict]:
    if section in ("cameras", "lenses"):
        return _equipment(db, rel, section)
    if section == "imports":
        nodes: dict[str, JsonDict] = {}
        children = defaultdict(list)
        for row in db.library.imports(workspace, rel=rel):
            stamp = row["stamp"]
            key = canonical([row["id"], stamp])
            parent = None
            context = ""
            label = stamp
            if row["id"] is not None:
                context = f"{stamp} · {row['workspace']}"
                label = row["name"]
                parent = canonical([None, stamp[:7]])
            elif len(stamp) == 7:
                parent = canonical([None, stamp[:4]])
            children[parent].append(key)
            nodes[key] = dict(id=key, label=label, op="exact", context=context, parent=parent, count=row["total"])
        compact(nodes, children)
        return list(nodes.values())
    # Suggestions never create a collection. Choosing one saves the displayed
    # bounds so that importing a later shoot cannot shift a named trip.
    spans: list[JsonDict] = []
    for row in db.library.days(rel):
        try:
            day = date.fromisoformat(row["day"])
        except ValueError:
            continue
        if not spans or (day - spans[-1]["last"]).days > 2:
            spans.append(dict(first=day, last=day, count=0))
        spans[-1]["last"] = day
        spans[-1]["count"] += row["total"]
    return [
        dict(
            id=canonical([str(s["first"]), str(s["last"])]),
            visible=True,
            op="exact",
            label=f"{s['first']} – {s['last']}",
            count=s["count"],
            context="Suggested from capture dates",
        )
        for s in reversed(spans)
        if s["first"] != s["last"]
    ]
