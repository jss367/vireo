"""Keep blind predictions, suggestions, audit samples and actual work separate."""

from __future__ import annotations

import math
import secrets
import time
from typing import TYPE_CHECKING

from services import import_policy, import_review_queue, import_reviews
from services.import_reviews import DONE, Conflict, fingerprint

if TYPE_CHECKING:
    from sqlite3 import Row

    from db import Database
    from services.service_types import JobDict, JsonDict


def _compact(packet: JsonDict) -> JsonDict:
    proposals = packet["proposals"]
    tracking = proposals["tracking"]
    result = {"tracks": tracking["tracks"], "stops": tracking["stops"], "tracking_recipe": tracking["recipe"]}
    if "species" in proposals:
        species = proposals["species"]
        return {**result, "recipe": species["recipe"], "photos": [
            {"photo_id": p["photo_id"], "identities": [i["key"] for i in p["identities"]],
             "complete": p["all_subjects_supported"],
             "unlocalized": sorted(set(p.get("unresolved_ids", [])) - {s["detection_id"] for s in p["subjects"]}),
             "subjects": [
                 {"detection_id": s["detection_id"], "basis": s["basis"],
                  "identity": (s["identity"] or {}).get("key"), "support": s.get("support"),
                  "sources": s["sources"]} for s in p["subjects"]]} for p in species["photos"]]}
    quality = proposals["quality"]
    return {**result, "recipe": quality["recipe"], "control_id": quality["control_id"],
            "alternatives": [{k: a[k] for k in ("photo_id", "score", "basis", "difference")}
                             for a in quality["alternatives"]], "unranked_ids": quality["unranked_ids"]}


def build(db: Database, run: Row, jobs: list[JobDict], action: str, group: str, blind: bool) -> JsonDict:
    policy = import_policy.controls(run, import_policy.entries(db, run))[action]
    task = import_policy.ACTIONS[action]
    packet = import_review_queue.queue(db, run, task, jobs, group_key=group, proposals=True)
    if blind and packet["group"]["status"] != "unstarted":
        raise Conflict("Save blind proposals before starting review.")
    changes = import_policy.changes(db, run, packet, policy) if action == "species" and not blind else []
    selected = {c["photo_id"] for c in changes}
    return {"action": action, "task": task, "policy": policy, "group_key": group,
            "revision": packet["revision"], "version": packet["proposals"]["version"], "blind": blind,
            "photo_ids": packet["group"]["photo_ids"], "changes": changes,
            "review_ids": [pid for pid in packet["group"]["pending_ids"] if pid not in selected],
            "prediction": _compact(packet)}


def _sample(plan: JsonDict) -> JsonDict:
    ids = plan["photo_ids"]
    prediction = plan["prediction"]
    random = secrets.SystemRandom()
    accepted = {item["photo_id"] for item in plan["changes"]}
    remaining = [pid for pid in ids if pid not in accepted]
    hard = [p["photo_id"] for p in prediction.get("photos", []) if not p["complete"]]
    hard.extend(prediction.get("unranked_ids", []))
    hard.extend(p["photo_id"] for p in prediction.get("alternatives", [])[-1:])
    return {"random": random.sample(ids, math.ceil(len(ids) / 10)),
            "additions": random.sample(sorted(accepted), math.ceil(len(accepted) / 10)),
            "unchanged": random.sample(remaining, math.ceil(len(remaining) / 10)), "targeted": hard}


def _public(item: JsonDict, *, reveal: bool = False) -> JsonDict:
    plan = item["payload"]
    if plan["blind"] and not reveal:
        plan = {k: plan[k] for k in ("blind", "action", "task", "revision", "photo_ids")}
    return {"token": item["token"], "saved_at": item["recorded_at"], **plan}


def prepare(db: Database, run: Row, jobs: list[JobDict], body: JsonDict) -> JsonDict:
    action, group = body["action"], body["group_key"]
    events = import_policy.entries(db, run)
    if (not isinstance(group, str) or not group or not isinstance(action, str)
            or action not in import_policy.controls(run, events)):
        raise ValueError("Choose an action and a group in this review")
    blind = body["operation"] == "observe"
    start = time.monotonic()
    plan = build(db, run, jobs, action, group, blind)
    return {"plan": plan, "processing_ms": round(1000 * (time.monotonic() - start))}


def freeze(db: Database, run: Row, prepared: JsonDict) -> JsonDict:
    plan = prepared["plan"]
    blind, action = plan["blind"], plan["action"]
    events = import_policy.entries(db, run)
    if (plan["revision"] != db.import_reviews.revision(run["id"])
            or plan["policy"] != import_policy.controls(run, events).get(action)):
        raise Conflict("Review advanced during analysis. Refresh before saving the proposal.")
    if db.import_reviews.visible(run["id"], plan["photo_ids"]) != set(plan["photo_ids"]):
        raise Conflict("The selection changed")
    token = fingerprint([run["id"], run["workspace_id"], plan])
    for event in events:
        if event["event"] != "proposal":
            continue
        if event["token"] == token:
            return _public(event)
        other = event["payload"]
        if (other["task"] == plan["task"] and (blind or other["blind"])
                and not (blind and other["blind"] and action != other["action"])
                and not set(plan["photo_ids"]).isdisjoint(other["photo_ids"])):
            raise Conflict("Already observed or previewed. Preserve the first prediction for this comparison.")
    plan.update(sample=_sample(plan), processing_ms=prepared["processing_ms"])
    import_policy.save(db, run, action, "proposal", token, plan)
    return _public(import_policy.entries(db, run)[-1])


def find(db: Database, run: Row, token: str) -> JsonDict:
    for item in import_policy.entries(db, run):
        if item["event"] == "proposal" and item["token"] == token:
            ids = item["payload"]["photo_ids"]
            if db.import_reviews.visible(run["id"], ids) == set(ids):
                return item
    raise Conflict("Refresh the proposal in the active workspace")


def _ready(plan: JsonDict, state: import_reviews.TaskState) -> bool:
    for pid in plan["photo_ids"]:
        outcome = state.outcomes.get(pid)
        if outcome not in DONE or (plan["blind"] and (outcome not in state.inspected or pid not in state.inspected[outcome])):
            return False
    return True


def guard_blind(db: Database, run: Row, task: str, ids: list[int]) -> None:
    frozen = [e["payload"] for e in import_policy.entries(db, run) if e["event"] == "proposal"
              and e["payload"]["blind"] and e["payload"]["task"] == task]
    if frozen:
        state = import_reviews.replay(db, run)[0][task]
        if any(not set(ids).isdisjoint(p["photo_ids"]) and not _ready(p, state) for p in frozen):
            raise Conflict("Finish blind review before opening experimental suggestions")


def inspect(db: Database, run: Row, body: JsonDict) -> JsonDict:
    item = find(db, run, body["token"])
    plan = item["payload"]
    tasks, revision = import_reviews.replay(db, run)
    state = tasks[plan["task"]]
    if body["operation"] == "reveal":
        if plan["blind"] and not _ready(plan, state):
            raise Conflict("Finish individual judgments before revealing a blind proposal")
        return _public(item, reveal=True)
    pid, result, actor = body["photo_id"], body["result"], body["actor"]
    if (type(pid) is not int or pid not in plan["photo_ids"] or actor not in import_reviews.ACTORS
            or result not in ("ok", "wrong_subject", "lost_keeper", "incorrect", "uncertain")):
        raise ValueError("Supply an audit result, reviewer and photo in this proposal")
    payload = {"proposal": item["token"], "photo_id": pid, "result": result, "actor": actor}
    key = fingerprint([item["token"], pid, actor])
    for event in import_policy.entries(db, run):
        if event["event"] == "audit" and event["token"] == key:
            if event["payload"] != payload:
                raise Conflict("This audit is already recorded")
            return {"revision": revision, "duplicate": True}
    if state.outcomes.get(pid) not in DONE or (plan["blind"] and not _ready(plan, state)):
        raise Conflict("Audit only after completing review")
    for activity in (["audit"] if result == "ok" else ["audit", "reopen"]):
        receipt = import_reviews.record(db, {
            "expected_workspace_id": run["workspace_id"], "run_key": run["run_key"],
            "expected_revision": body["expected_revision"] if activity == "audit" else revision,
            "request_id": activity + "-" + key, "actor": actor, "task": plan["task"],
            "activity": activity, "photo_ids": [pid],
        })
        if receipt["duplicate"]:
            raise Conflict("An earlier report used this audit identifier")
        revision = receipt["revision"]
    import_policy.save(db, run, item["action"], "audit", key, payload)
    return {"revision": revision, "reopened": result != "ok", "duplicate": False}


def report(db: Database, run: Row, states: dict[str, import_reviews.TaskState]) -> JsonDict:
    events = import_policy.entries(db, run)
    policies = import_policy.controls(run, events)
    result: JsonDict = {"policies": policies, "proposals": [], "processing_ms": 0, "verified_writes": 0,
                        "audit_count": 0, "audit_failures": 0, "changed": {}, "unavailable": 0}
    current = import_reviews.catalog(db, run["id"])
    result["unavailable"] = run["photo_count"] - len(current)
    for task, state in states.items():
        result["changed"][task] = [pid for pid, (decision, location) in state.checks.items()
                                   if pid in current and decision and state.outcomes.get(pid) in DONE
                                   and (decision != current[pid][task] or location != current[pid]["location"])]
    applied = {e["token"]: e["payload"] for e in events if e["event"] == "applied"}
    audited: dict[str, list[JsonDict]] = {}
    for event in events:
        p = event["payload"]
        if event["event"] == "audit":
            result["audit_count"] += 1
            result["audit_failures"] += int(p["result"] != "ok")
            if p["photo_id"] in current:
                audited.setdefault(p["proposal"], []).append(p)
        if event["event"] == "applied":
            result["verified_writes"] += len(p["photo_ids"])
    outstanding = 0
    for event in events:
        if event["event"] != "proposal":
            continue
        plan = event["payload"]
        result["processing_ms"] += plan["processing_ms"]
        if not set(plan["photo_ids"]).issubset(current):
            continue
        token = event["token"]
        ready = _ready(plan, states[plan["task"]])
        if token in applied:
            sampled = {pid for ids in plan["sample"].values() for pid in ids}
            outstanding += len(sampled - {a["photo_id"] for a in audited.get(token, [])})
        result["proposals"].append({"token": token, "action": event["action"], "saved_at": event["recorded_at"],
                                    "blind": plan["blind"], "photo_count": len(plan["photo_ids"]),
                                    "ready": ready, "sample": plan["sample"] if ready else None,
                                    "receipt": applied.get(token), "audits": audited.get(token, [])})
    result["outstanding_audits"] = outstanding
    result["sidecar_pending"] = sum(row["sidecar_pending"] for row in current.values())
    result["comparable"] = bool(not outstanding and not result["unavailable"] and not any(result["changed"].values())
                                and not result["audit_failures"] and not result["sidecar_pending"]
                                and all(len(s.checks) == run["photo_count"]
                                        and all(c[0] for c in s.checks.values())
                                        and all(v in DONE for v in s.outcomes.values()) for s in states.values()))
    return result


def scorecard(db: Database, run: Row) -> JsonDict:
    state = import_reviews.replay(db, run)
    return {**import_reviews.scorecard(db, run, state=state), "review": report(db, run, state[0])}
