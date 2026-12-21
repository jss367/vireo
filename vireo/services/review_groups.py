"""Read a saved grouping without scoring, repairing or rewriting it."""

from __future__ import annotations

import hashlib
import json
import os
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from db import Database
    from services.service_types import JobDict, JsonDict


def grouping_jobs(jobs: list[JobDict], workspace: int) -> list[JsonDict]:
    result = []
    for job in jobs:
        if job.get("workspace_id") != workspace or job["status"] not in ("queued", "running", "pausing", "paused"):
            continue
        config = job.get("config") or {}
        if job["type"] == "pipeline":
            if config.get("skip_regroup") is True and not config.get("review_mode"):
                continue
        elif job["type"] != "regroup":
            continue
        result.append({"id": job["id"], "status": job["status"]})
    return result


def _members(value: object) -> list[int]:
    if not isinstance(value, list) or any(type(i) is not int or not 0 < i < 2**63 for i in value):
        raise ValueError("Invalid group members")
    if len(set(value)) != len(value):
        raise ValueError("Repeated group member")
    return value


def _encounters(data: JsonDict) -> list[tuple[list[int], list[list[int]]]]:
    seen: set[int] = set()
    result = []
    for encounter in data["encounters"]:
        ids = _members(encounter["photo_ids"])
        if seen.intersection(ids):
            raise ValueError("Photo in multiple encounters")
        seen.update(ids)
        remaining = set(ids)
        bursts = []
        for burst in encounter.get("bursts", []):
            members = _members(burst["photo_ids"] if isinstance(burst, dict) else burst)
            if not remaining.issuperset(members):
                raise ValueError("Repeated or misplaced burst member")
            remaining.difference_update(members)
            bursts.append(members)
        result.append((ids, bursts))
    return result


def _digest(kind: str, ids: list[int], bursts: list[list[int]] | None = None) -> str:
    payload = json.dumps([kind, ids, bursts], separators=(",", ":"))
    return "v1:" + hashlib.sha256(payload.encode()).hexdigest()


def saved_groups(db: Database, scope: list[int], *, exact: bool = False) -> JsonDict:
    """Optionally clip to an exact review and mark bursts whose neighbors were omitted."""
    from pipeline import load_results_raw

    def unavailable(reason: str) -> JsonDict:
        return {"error": "Grouping unavailable", "reason": reason, "encounters": [], "ungrouped": scope}

    try:
        data = load_results_raw(os.path.dirname(db._db_path), db.require_workspace_id(), quarantine=False)
        if data is None:
            return unavailable("No saved grouping")
        groups = _encounters(data)
    except (OSError, ValueError, KeyError, TypeError, RecursionError):
        return unavailable("Unreadable or inconsistent saved grouping")

    selected = set(scope)
    relevant = [(ids, bursts) for ids, bursts in groups if not selected.isdisjoint(ids)]
    if not relevant:
        return unavailable("No collection photos in saved grouping")
    visible = set(db.photo_visibility.visible_photo_ids(pid for ids, _ in relevant for pid in ids))
    if exact:
        visible.intersection_update(selected)
    encounters = []
    for ids, bursts in relevant:
        members = [pid for pid in ids if pid in visible]
        retained = []
        for burst in bursts:
            subset = [pid for pid in burst if pid in visible]
            if subset:
                item = {"photo_ids": subset, "digest": _digest("burst", subset)}
                if exact:
                    item["partial"] = len(subset) != len(burst)
                retained.append(item)
        boundaries = [item["photo_ids"] for item in retained]
        encounters.append({
            "photo_ids": members,
            "digest": _digest("encounter", members, boundaries),
            "bursts": retained,
        })
    return {"encounters": encounters, "ungrouped": [pid for pid in scope if pid not in visible]}
