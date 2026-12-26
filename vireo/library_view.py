"""Versioned, immutable description of a photo set. No session or database state."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from typing import Any

from repositories.collections import COLLECTION_RULE_FIELDS

AXES = {"species": "species_branch", "places": "place_branch", "dates": "capture_period"}
EXTRA_AXES = {"cameras", "lenses", "imports", "trips"}
_DATE_OR_FOLDER_RULES = {
    ("capture_period", "under"),
    ("capture_period", "days"),
    ("timestamp", "between"),
    ("direct_folder", "exact"),
    ("direct_folder", "under"),
    ("folder", "under"),
    ("folder", "is"),
    ("folder", "equals"),
}


def positive(value: object) -> int:
    if type(value) is not int or not 0 < value < 2**63:
        raise ValueError("Expected a positive identifier")
    return value


def canonical(value: object) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def digest(value: object) -> str:
    return hashlib.sha256(canonical(value).encode()).hexdigest()


def _validate(node: Any, depth: int = 0) -> None:
    if depth > 12 or not isinstance(node, dict):
        raise ValueError("Invalid filter")
    if "rules" in node:
        if (
            "field" in node
            or not isinstance(node["rules"], list)
            or node.get("mode", "all") not in ("all", "any", "none")
        ):
            raise ValueError("Invalid filter group")
        for child in node["rules"]:
            _validate(child, depth + 1)
        return
    field = node.get("field")
    if not isinstance(field, str):
        raise ValueError("Missing filter field")
    if field not in COLLECTION_RULE_FIELDS:
        raise ValueError(f"Unsupported photo filter {field}")
    if field in (*AXES.values(), "direct_folder"):
        if node.get("workspace_id") is not None:
            raise ValueError("This filter belongs to another source")
        node["workspace_id"] = None
    if field == "photo_ids":
        if not isinstance(node.get("value"), list):
            raise ValueError("Invalid photo list")
        for pid in node["value"]:
            positive(pid)


def _within_date_or_folder(node: dict[str, Any]) -> bool:
    """Whether every photo matching ``node`` falls in a chosen date span or folder."""
    if "rules" not in node:
        return (node["field"], node.get("op")) in _DATE_OR_FOLDER_RULES
    inside = [_within_date_or_folder(child) for child in node["rules"]]
    mode = node.get("mode", "all")
    if mode == "all":
        return any(inside)
    return mode == "any" and bool(inside) and all(inside)


@dataclass(frozen=True)
class LibraryView:
    definition: str

    @property
    def data(self) -> dict[str, Any]:
        return json.loads(self.definition)

    @classmethod
    def parse(cls, raw: Any) -> LibraryView:
        if not isinstance(raw, dict) or type(raw.get("version")) is not int or raw["version"] != 1:
            raise ValueError("Unsupported view version")
        if raw.keys() - {"source", "version", "rules", "choices", "visual", "catalog"}:
            raise ValueError("Unrecognized view constraints")
        text = canonical(raw)
        if len(text) > 512_000:
            raise ValueError("This view is too large")
        value = json.loads(text)
        source = value.get("source")
        if source != {"kind": "library"}:
            if not isinstance(source, dict) or set(source) != {"kind", "id"} or source["kind"] != "imported":
                raise ValueError("Reopen this selection from Saved views")
            positive(source["id"])
        rules = value.get("rules", [])
        _validate({"rules": rules} if isinstance(rules, list) else rules)
        choices = value.get("choices", {})
        if not isinstance(choices, dict) or choices.keys() - {*AXES, *EXTRA_AXES, "folders"}:
            raise ValueError("Unknown navigation section")
        for axis, choice in choices.items():
            allowed = {"id", "op", "exclude", "include"} if axis == "folders" else {"id", "op"}
            if not isinstance(choice, dict) or not {"id", "op"} <= set(choice) <= allowed:
                raise ValueError("Invalid navigation choice")
            if axis == "folders":
                if choice["id"] is None:
                    raise ValueError("The saved folder was removed. Choose a new folder.")
                ids = choice["id"] if isinstance(choice["id"], list) else [choice["id"]]
                excluded = choice.get("exclude", [])
                if not ids or not isinstance(excluded, list):
                    raise ValueError("Choose at least one folder")
                for folder_id in [*ids, *excluded]:
                    positive(folder_id)
                manual = choice.get("include")
                if "include" in choice:
                    if not isinstance(manual, dict) or set(manual) != {"field", "value"} or manual["field"] != "photo_ids":
                        raise ValueError("Invalid included photos")
                    _validate(manual)
                if choice["op"] not in ("exact", "under"):
                    raise ValueError("Unknown folder operation")
            elif not isinstance(choice["id"], str) or not isinstance(choice["op"], str):
                raise ValueError("Invalid navigation identity")
        return cls(canonical(value))

    def rules(self, skip: str = "") -> list[dict[str, Any]]:
        data = self.data
        base = data.get("rules", [])
        rules = base if isinstance(base, list) else [base]
        if data["source"]["kind"] == "imported":
            rules.append({"field": "imported_set", "value": data["source"]["id"]})
        for axis, item in data.get("choices", {}).items():
            if axis == skip or axis in EXTRA_AXES:
                continue
            if axis == "folders":
                if item.get("exclude"):
                    rules.append({"mode": "none", "rules": [
                        dict(field="direct_folder", op="under", value=item["exclude"], workspace_id=None)
                    ]})
                if "include" in item:
                    ids = item["id"] if isinstance(item["id"], list) else [item["id"]]
                    branches = dict(field="direct_folder", op=item["op"], value=ids, workspace_id=None)
                    rules.append({"mode": "any", "rules": [branches, item["include"]]})
                    continue
                if item["op"] == "under" and isinstance(item["id"], int):
                    continue
            rules.append(
                dict(
                    field=AXES.get(axis, "direct_folder"),
                    op=item["op"],
                    value=item["id"],
                    workspace_id=None,
                )
            )
        return rules

    def folder(self, skip: str = "") -> int | None:
        folder = self.data.get("choices", {}).get("folders")
        if folder and "include" not in folder and isinstance(folder["id"], int) and folder["op"] == "under":
            return folder["id"] if skip != "folders" else None
        return None

    def default_sort(self) -> str:
        """The photo order when the user has not picked one.

        A date, trip or folder reads in shooting order, so bursts play forward.
        Wider views open on the newest photos.
        """
        data = self.data
        choices = data.get("choices", {})
        if "folders" in choices or "trips" in choices or choices.get("dates", {}).get("op") in ("under", "days"):
            return "date"
        rules = data.get("rules", [])
        node = {"rules": rules} if isinstance(rules, list) else rules
        return "date" if _within_date_or_folder(node) else "date_desc"
