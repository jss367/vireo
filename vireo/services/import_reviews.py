"""Measure reported review work independently of photo edits and model predictions."""

from __future__ import annotations

import hashlib
import json
import re
from collections import Counter
from dataclasses import dataclass, field
from itertools import groupby
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from sqlite3 import Row

    from db import Database
    from services.service_types import JsonDict


TASKS = ("quality", "species")
ACTORS = ("agent", "photographer")
ACTIVITIES = ("inspect", "decide", "defer", "unresolved", "approve_batch", "assist", "audit", "reopen", "unknown")
DONE = ("approved", *ACTORS)
IDENTIFIER = re.compile(r"[a-zA-Z0-9][a-zA-Z0-9_.-]{0,95}")


class Conflict(Exception):
    """The requested scope or revision no longer matches the current run."""


def _key(value: object) -> str:
    if not isinstance(value, str) or not IDENTIFIER.fullmatch(value):
        raise ValueError("Use an identifier of up to 96 letters, digits, dots, underscores or hyphens")
    return value


def _ids(values: object, limit: int | None = None) -> list[int]:
    if (not isinstance(values, list) or not values or (limit is not None and len(values) > limit)
            or any(type(v) is not int or not 0 < v < 2**63 for v in values)
            or len(set(values)) != len(values)):
        raise ValueError("Expected a nonempty list of distinct positive IDs" + (f" (maximum {limit})" if limit else ""))
    return sorted(values)


def _import_scope(db: Database, collections: list[int]) -> tuple[set[int], set[int]]:
    """Snapshot recorded imports, including offline originals and overlapping retries."""
    ids: set[int] = set()
    library: set[int] = set()
    for cid in collections:
        collection = db.collections.get(cid)
        origin = db.collections.import_provenance(cid)
        if (collection is None or origin is None or not origin["import_recorded_at"]
                or collection["visual_json"] is not None):
            raise Conflict("Select recorded imports in the library")
        try:
            rules = json.loads(collection["rules"])
        except (TypeError, ValueError) as exc:
            raise Conflict("Cannot read the recorded import selection") from exc
        if (not isinstance(rules, list) or len(rules) != 1 or not isinstance(rules[0], dict)
                or rules[0].keys() != {"field", "value"} or rules[0]["field"] != "photo_ids"):
            raise Conflict("The import no longer has a fixed photo selection")
        members = _ids(rules[0]["value"])
        if len(members) != origin["original_import_count"]:
            raise Conflict("The collection size no longer matches the recorded import")
        ids.update(members)
        library.update(db.import_reviews.library_import(cid).intersection(members))
    workspace = ids - library
    if len(db.photo_visibility.visible_photo_ids(workspace)) != len(workspace):
        raise Conflict("Some imported photos are unavailable in the library")
    return ids, library


def start(
    db: Database, body: JsonDict, version: str, build_commit: str | None,
) -> JsonDict:
    """Start once per client key. Resuming never re-evaluates mutable collections."""
    if set(body) != {"expected_workspace_id", "run_key", "collection_ids", "tasks"}:
        raise ValueError("Supply expected_workspace_id, run_key, collection_ids and tasks")
    key = _key(body["run_key"])
    collections = _ids(body["collection_ids"], 100)
    tasks = body["tasks"]
    if (not isinstance(tasks, list) or not tasks or any(t not in TASKS for t in tasks)
            or len(set(tasks)) != len(tasks)):
        raise ValueError("Choose quality, species or both once each")
    scope = json.dumps({"collection_ids": collections, "tasks": sorted(tasks)})
    repo = db.import_reviews
    run = repo.find(key)
    if run is None:
        ids, library = _import_scope(db, collections)
        repo.start(key, scope, ids, version, build_commit, library)
        run = repo.find(key)
        assert run is not None
    elif run["scope"] != scope:
        raise Conflict("That run key already names a different review scope")
    return {**_metadata(run), "revision": repo.revision(run["id"])}


def _metadata(run: Row) -> JsonDict:
    fields = ("run_key", "workspace_id", "started_at", "app_version", "build_commit", "photo_count")
    return {k: run[k] for k in fields} | json.loads(run["scope"])


def lookup(db: Database, key: str) -> Row:
    run = db.import_reviews.find(_key(key))
    if run is None:
        raise LookupError("Review run not found in this library")
    return run


def fingerprint(value: object) -> str:
    return hashlib.sha256(json.dumps(value, separators=(",", ":"), sort_keys=True).encode()).hexdigest()


def catalog(db: Database, rid: int, ids: list[int] | None = None) -> dict[int, JsonDict]:
    """Compare the catalog without copying coordinates or attribution text into history."""
    result = {}
    for pid, rows in groupby(db.import_reviews.catalog(rid, ids), key=lambda row: row["id"]):
        labels = list(rows)
        row = labels[0]
        species = [(r["keyword_id"], r["name"], r["taxon_id"], r["source_taxon_id"], r["source"], r["species_provenance"])
                   for r in labels if r["is_species"] or r["type"] == "taxonomy"]
        # A place's coordinates are the effective location of photos without GPS.
        places = [(r["keyword_id"], r["name"], r["parent_id"], r["source"], r["place_lat"], r["place_lon"])
                  for r in labels if r["type"] == "location"]
        result[pid] = {
            "quality": fingerprint([row["flag"], row["rating"], row["flag_source"], row["flag_reason"],
                                    row["keeper_photo_id"]]),
            "species": fingerprint(species),
            "location": fingerprint([places, row["latitude"], row["longitude"], row["lat"], row["lon"],
                                     row["fingerprint"]]),
            "sidecar_pending": bool(row["pending"]),
            "online": row["folder_status"] in ("ok", "partial"),
        }
    return result


def record(db: Database, body: JsonDict, *, automatic: bool = False) -> JsonDict:
    """Append one homogeneous report under the writer lock without changing any photo."""
    if set(body) != {"expected_workspace_id", "run_key", "request_id", "expected_revision",
                     "actor", "activity", "task", "photo_ids"}:
        raise ValueError("Supply expected_workspace_id, run_key, request_id, expected_revision, actor, activity, task and photo_ids")
    run = lookup(db, body["run_key"])
    rid = run["id"]
    request_id = _key(body["request_id"])
    actor, activity, task = body["actor"], body["activity"], body["task"]
    allowed = ("automate",) if automatic else ACTIVITIES
    if actor not in ACTORS or activity not in allowed or task not in json.loads(run["scope"])["tasks"]:
        raise ValueError("Unknown actor, activity or task outside this review")
    revision = body["expected_revision"]
    if type(revision) is not int or not 0 <= revision < 2**63:
        raise ValueError("Expected a nonnegative integer revision")
    ids = _ids(body["photo_ids"], 500)
    digest = hashlib.sha256(json.dumps([task, actor, activity, ids]).encode()).hexdigest()
    repo = db.import_reviews
    previous = repo.receipt(rid, request_id)
    current = repo.revision(rid)
    if previous is not None:
        if previous["digest"] != digest:
            raise Conflict("That request ID was already used for a different report")
        return {"revision": current, "recorded_revision": previous["revision"], "duplicate": True}
    if revision != current:
        raise Conflict("Review advanced. Read the latest scorecard before reporting more work.")
    if repo.visible(rid, ids) != set(ids):
        raise Conflict("Some photos are outside this review or no longer available")
    repo.append(rid, current + 1, request_id, digest, task, actor, activity, ids)
    if activity in ("decide", "assist", "approve_batch", "automate"):
        observed = catalog(db, rid, ids)
        repo.checks(rid, current + 1, ((pid, observed[pid][task], observed[pid]["location"]) for pid in ids))
    return {"revision": current + 1, "recorded_revision": current + 1, "duplicate": False}


@dataclass
class TaskState:
    # Outcomes are exclusive. Effort can involve both reviewers and many visits.
    outcomes: dict[int, str] = field(default_factory=dict)
    judgment: dict[int, str] = field(default_factory=dict)
    inspected: dict[str, set[int]] = field(default_factory=lambda: {actor: set() for actor in ACTORS})
    visits: Counter[str] = field(default_factory=Counter)
    approvals: set[int] = field(default_factory=set)
    audits: int = 0
    checks: dict[int, tuple[str, str]] = field(default_factory=dict)

    def apply(self, event: Row) -> None:
        pid, actor, activity = event["photo_id"], event["actor"], event["activity"]
        if activity in ("inspect", "decide", "defer", "unresolved", "audit"):
            self.inspected[actor].add(pid)
            self.visits[actor] += 1
        if activity == "audit":
            self.audits += 1
            return
        if activity in ("approve_batch", "automate"):
            if activity == "approve_batch":
                self.approvals.add(event["revision"])
            # A broad approval cannot silently settle an outstanding exception
            # or fill gaps in attribution, even when the report covers it.
            if self.outcomes.get(pid) not in ("deferred", "unresolved", "unknown"):
                if self.outcomes.get(pid) not in DONE:
                    self.checks[pid] = (event["decision"], event["location"])
                self.outcomes[pid] = self.judgment.get(pid, "approved")
            return
        if activity in ("decide", "assist"):
            self.checks[pid] = (event["decision"], event["location"])
            self.judgment[pid] = actor
            self.outcomes[pid] = actor
        elif activity in ("unresolved", "defer", "inspect"):
            self.judgment[pid] = actor
            self.outcomes[pid] = {"defer": "deferred", "inspect": "pending"}.get(activity, activity)
        else:
            self.outcomes[pid] = "pending" if activity == "reopen" else "unknown"

    def summary(self, count: int) -> JsonDict:
        states = Counter(self.outcomes.values())
        states["pending"] += count - len(self.outcomes)
        return {
            "outcomes": {k: states[k] for k in (*DONE, "deferred", "unresolved", "unknown", "pending")},
            "report_counts": {actor: self.visits[actor] for actor in ACTORS},
            "batch_approvals": len(self.approvals), "audit_inspections": self.audits,
            **_rates(count, sum(states[k] for k in DONE), states["approved"], self.inspected),
        }


def _rates(count: int, completed: int, approved: int, inspected: dict[str, set[int]]) -> JsonDict:
    return {
        "completed": completed, "vireo_handled": approved,
        "vireo_percent": round(100 * approved / count, 2),
        "inspected": {actor: len(ids) for actor, ids in inspected.items()},
        "agent_per_1000": round(1000 * len(inspected["agent"]) / count, 1),
    }


def replay(db: Database, run: Row) -> tuple[dict[str, TaskState], int]:
    tasks = {name: TaskState() for name in json.loads(run["scope"])["tasks"]}
    revision = 0
    for event in db.import_reviews.events(run["id"]):
        tasks[event["task"]].apply(event)
        revision = event["revision"]
    return tasks, revision


def scorecard(db: Database, run: Row, *, state: tuple[dict[str, TaskState], int] | None = None) -> JsonDict:
    """Rebuild from local reports. Missing reports are never evidence of automation."""
    meta = _metadata(run)
    tasks, revision = state or replay(db, run)
    count = run["photo_count"]
    reviewed = {actor: set().union(*(task.inspected[actor] for task in tasks.values())) for actor in ACTORS}
    completed = set.intersection(*(
        {pid for pid, state in task.outcomes.items() if state in DONE} for task in tasks.values()
    ))
    approved = sum(all(t.outcomes[pid] == "approved" for t in tasks.values()) for pid in completed)
    return {
        **meta, "revision": revision, "basis": "reported_activity",
        "overall": _rates(count, len(completed), approved, reviewed),
        "by_task": {key: task.summary(count) for key, task in tasks.items()},
    }
