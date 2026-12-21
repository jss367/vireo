"""Apply a server-frozen additive species selection under Vireo's normal decision locks."""

from __future__ import annotations

import copy
import os
from typing import TYPE_CHECKING

from services import import_policy, import_proposals, import_reviews, prediction_decisions
from services.bulk_species_assignments import apply_assignments
from services.import_reviews import Conflict, fingerprint
from services.species_provenance import validate_provenance
from web.encounters import _CacheRestore, _commit_species_edit
from web.review_snapshots import _response, require_workspace

if TYPE_CHECKING:
    from sqlite3 import Row

    from db import Database
    from flask import Response
    from flask.typing import ResponseReturnValue
    from services.service_types import JobDict, JsonDict, JsonError


def _save(db: Database, run: Row, body: JsonDict, plan: JsonDict, cache: JsonDict) -> tuple[JsonDict, JsonDict]:
    assignments = []
    ids = []
    token = body["token"]
    automatic = body["mode"] == "automatic"
    actor = "Vireo" if automatic else body["actor"]
    for change in plan["changes"]:
        pid = change["photo_id"]
        ids.append(pid)
        did = change["detection_id"]
        provenance = validate_provenance(db, [pid], {
            "method": "model_proposed", "reviewer": actor, "reason": "Single animal with corroborating predictions",
            "evidence_source": "Vireo import proposal " + token, "detection_id": did, "subject_photo_id": pid,
        })
        assignments.append({"species": change["species"], "keyword_id": change["keyword_id"],
                            "photo_ids": [pid], "detection_ids": [did], "low_confidence_photo_ids": [],
                            "provenance": provenance})
    result = apply_assignments(db, cache, assignments, before=copy.deepcopy(cache))
    if result["changed_photo_ids"] != sorted(ids) or not result["undo"]:
        raise Conflict("Incomplete batch. No assignments saved.")
    for change in plan["changes"]:
        rows = db.species_provenance.assignments(change["photo_id"])
        if (len(rows) != 1 or rows[0]["keyword_id"] != change["keyword_id"]
                or rows[0].get("detection_id") != change["detection_id"] or rows[0]["method"] != "model_proposed"):
            raise Conflict("Could not verify each assignment. No assignments saved.")
    status = import_reviews.record(db, {
        "expected_workspace_id": run["workspace_id"], "run_key": run["run_key"], "task": "species",
        "expected_revision": plan["revision"], "request_id": "apply-" + token, "photo_ids": ids,
        "actor": body["actor"], "activity": "automate" if automatic else "approve_batch",
    }, automatic=automatic)
    if status["duplicate"]:
        raise Conflict("Review receipt already claimed")
    current = import_reviews.catalog(db, run["id"], ids)
    pending = [pid for pid in ids if current[pid]["sidecar_pending"]]
    receipt = {"token": token, "mode": body["mode"], "actor": body["actor"], "photo_ids": ids,
               "revision": status["revision"], "undo": result["undo"], "sidecar_pending_ids": pending}
    import_policy.save(db, run, "species", "applied", token, receipt)
    return {**receipt, "duplicate": False}, cache


def _locked(db: Database, jobs: list[JobDict], body: JsonDict, restore: _CacheRestore) -> Response:
    from pipeline import load_results_raw

    require_workspace(db, body["expected_workspace_id"], [])
    run = import_reviews.lookup(db, body["run_key"])
    token = body["token"]
    plan = import_proposals.find(db, run, token)["payload"]
    for event in import_policy.entries(db, run):
        if event["event"] == "applied" and event["token"] == token:
            previous = event["payload"]
            if body["actor"] != previous["actor"] or body["mode"] != previous["mode"]:
                raise Conflict("This proposal already has an apply receipt")
            return _response({**previous, "duplicate": True})
    if (plan["action"] != "species" or not plan["changes"] or plan["blind"]
            or body["mode"] not in ("assist", "automatic") or body["mode"] != plan["policy"]["mode"]):
        raise Conflict("No released changes for this mode. Review the exceptions individually.")
    fresh = import_proposals.build(db, run, jobs, "species", plan["group_key"], False)
    if token != fingerprint([run["id"], run["workspace_id"], fresh]):
        raise Conflict("Scope, policy or evidence changed. Review a fresh preview.")
    directory = os.path.dirname(db._db_path)
    cache = load_results_raw(directory, db.require_workspace_id(), quarantine=False)
    if not cache:
        raise Conflict("Grouping unavailable")
    return _commit_species_edit(db, copy.deepcopy(cache), directory, lambda: _save(db, run, body, fresh, cache), restore)


def apply(db: Database, jobs: list[JobDict], body: JsonDict, json_error: JsonError) -> ResponseReturnValue:
    from pipeline_locks import acquire_workspace_regroup

    if (set(body) != {"expected_workspace_id", "run_key", "token", "mode", "actor"}
            or body["actor"] not in import_reviews.ACTORS):
        raise ValueError("Supply workspace, review, proposal token, actor and mode")
    with acquire_workspace_regroup(db.require_workspace_id()), _CacheRestore() as restore:
        return prediction_decisions.under_prediction_decision_lock(
            db, lambda: _locked(db, jobs, body, restore), json_error=json_error,
        )
