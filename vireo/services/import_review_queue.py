"""Replay the frozen import against current catalog evidence without applying edits."""

from __future__ import annotations

import json
from collections import Counter
from typing import TYPE_CHECKING

from focus_crop import valid_subject_box
from services import detection_store, import_reviews, review_groups
from services.import_reviews import DONE, Conflict, fingerprint

if TYPE_CHECKING:
    from sqlite3 import Row

    from db import Database
    from services.service_types import JobDict, JsonDict


def _bursts(saved: JsonDict, scope: set[int]) -> list[JsonDict]:
    """Intersect saved groups with this import. Keep uncovered frames explicit."""
    result = []
    remaining = scope.copy()
    for encounter in saved["encounters"]:
        parent = encounter["digest"]
        for burst in encounter["bursts"]:
            result.append({"encounter": parent, "photo_ids": burst["photo_ids"], "grouped": True,
                           "partial": burst["partial"]})
            remaining.difference_update(burst["photo_ids"])
    for pid in sorted(remaining):
        result.append({"encounter": None, "photo_ids": [pid], "grouped": False, "partial": False})
    return result


def _subjects(db: Database, ids: list[int]) -> dict[int, list[JsonDict]]:
    return {pid: [d for d in rows if d["category"] == "animal" and d["detector_model"] != "full-image"
                  and valid_subject_box({"box_" + key: d[key] for key in "xywh"})]
            for pid, rows in detection_store.get_detections_for_photos(db, ids).items()}


def _state(ids: list[int], pending: list[int], changes: dict[int, list[str]], outcomes: dict[int, str]) -> str:
    if changes:
        return "changed"
    if not pending:
        return "completed"
    if any(outcomes.get(pid) == "deferred" for pid in pending):
        return "deferred"
    if any(outcomes.get(pid) in ("unresolved", "unknown") for pid in pending):
        return "unresolved"
    return "in_progress" if any(pid in outcomes for pid in ids) else "unstarted"


def _summarize(
    burst: JsonDict, task: str, state: import_reviews.TaskState,
    catalog: dict[int, JsonDict], subjects: dict[int, list[JsonDict]],
) -> JsonDict:
    ids = burst["photo_ids"]
    checks = state.checks
    changed = {}
    unchecked = []
    pending = []
    for pid in ids:
        if state.outcomes.get(pid) not in DONE:
            pending.append(pid)
            continue
        decision, location = checks[pid]
        if not decision:
            unchecked.append(pid)
            continue
        fields = [field for field, before in ((task, decision), ("location", location))
                  if catalog[pid][field] != before]
        if fields:
            changed[pid] = fields
            pending.append(pid)
    missing = [pid for pid in ids if not subjects.get(pid)]
    offline = [pid for pid in ids if not catalog[pid]["online"]]
    blocked = set(missing + offline)
    status = _state(ids, pending, changed, state.outcomes)
    if not pending:
        action = "No open decisions."
    elif changed:
        action = "Check later catalog changes before accepting or revising the decision."
    elif offline:
        action = "Check offline folders. Review available frames separately."
    elif not burst["grouped"]:
        action = "Check the saved grouping before comparing this frame."
    elif burst["partial"]:
        action = "Only part of the saved burst belongs to this visible selection. Check its boundaries."
    elif missing:
        action = "Inspect full frames for missing subjects. Keep dependent comparisons open."
    elif task == "species":
        action = "Check predictions and alternate subjects before confirming labels."
    else:
        action = "Review all compositions and focus crops before choosing keepers."
    return {
        **burst, "status": status, "pending_ids": pending, "changed": changed, "unchecked_ids": unchecked,
        "missing_subject_ids": missing, "offline_ids": offline,
        "multiple_subject_ids": [pid for pid in ids if len(subjects.get(pid, [])) > 1],
        "sidecar_pending_ids": [pid for pid in ids if catalog[pid]["sidecar_pending"]],
        "inspectable_subject_ids": [pid for pid in pending if pid not in blocked],
        "next_action": action,
    }


def _counts(groups: list[JsonDict]) -> JsonDict:
    totals = Counter(g["status"] for g in groups)
    active = [g for g in groups if g["pending_ids"]]
    affected = [g for g in active if g["missing_subject_ids"]]
    deferred = [g for g in affected if g["status"] == "deferred"]
    return {
        "deferred_missing_subjects": sum(len(g["missing_subject_ids"]) for g in deferred),
        "deferred_affected_frames": sum(len(g["photo_ids"]) for g in deferred),
        "groups": len(groups), "open_groups": len(active),
        "by_status": {s: totals[s] for s in ("completed", "changed", "in_progress", "deferred",
                                            "unresolved", "unstarted")},
        "pending": sum(len(g["pending_ids"]) for g in active),
        "unchecked": sum(len(g["unchecked_ids"]) for g in groups),
        "ungrouped": sum(not g["grouped"] for g in groups),
        "sidecar_pending": sum(len(g["sidecar_pending_ids"]) for g in groups),
        "missing_subjects": sum(len(g["missing_subject_ids"]) for g in affected),
        "affected_frames": sum(len(g["photo_ids"]) for g in affected),
        "affected_groups": len(affected),
    }


def _matches(group: JsonDict, show: str) -> bool:
    if show == "all":
        return True
    if not group["pending_ids"]:
        return False
    if show == "open":
        return True
    if show == "blocked":
        return bool(group["missing_subject_ids"] or group["offline_ids"] or not group["grouped"] or group["partial"]
                    or group["status"] in ("deferred", "unresolved", "changed"))
    return not _matches(group, "blocked")


def _page(groups: list[JsonDict], version: str, show: str, limit: int, cursor: str | None) -> JsonDict:
    if show not in ("open", "all", "blocked", "ready") or not 1 <= limit <= 50:
        raise ValueError("Choose open, all, blocked or ready and a limit of 1 to 50 groups")
    selected = [g for g in groups if _matches(g, show)]
    start = 0
    if cursor is not None:
        start = next((i for i, group in enumerate(selected)
                      if fingerprint([version, show, group["key"]]) == cursor), -1)
        if start < 0:
            raise Conflict("Queue changed or cursor invalid. Refresh from the first page.")
    end = start + limit
    following = fingerprint([version, show, selected[end]["key"]]) if end < len(selected) else None
    return {"show": show, "groups": selected[start:end], "matching_groups": len(selected),
            "next_cursor": following}


def queue(
    db: Database, run: Row, task: str, jobs: list[JobDict], *, show: str = "open", limit: int = 10,
    cursor: str | None = None, group_key: str | None = None, proposals: bool = False,
) -> JsonDict:
    tasks, revision = import_reviews.replay(db, run)
    if task not in tasks:
        raise ValueError("Choose a task in this review")
    # Queue evidence and proposal readers share this request's connection.
    library = db.library.bind_import_review(db.catalog_key, run["id"])
    catalog = import_reviews.catalog(db, run["id"])
    ids = list(catalog)
    saved = review_groups.saved_groups(db, ids, exact=True)
    subjects = _subjects(db, ids)
    workspace = db.catalog_key
    regrouping = review_groups.grouping_jobs(jobs, workspace)
    bursts = _bursts(saved, set(ids))
    groups = [_summarize(b, task, tasks[task], catalog, subjects) for b in bursts]
    version = fingerprint([workspace, run["id"], revision, task, bursts, catalog, subjects, regrouping])
    for number, group in enumerate(groups, 1):
        group["number"] = number
        group["key"] = fingerprint([version, group["photo_ids"]])
    data = {
        "workspace_id": workspace, "run_key": run["run_key"], "task": task, "revision": revision,
        "version": version, "photo_count": run["photo_count"], "unavailable": run["photo_count"] - len(ids),
        "counts": _counts(groups), "grouping_error": saved.get("reason"), "grouping_jobs": regrouping,
        "recovery": recovery(db, json.loads(run["scope"])["collection_ids"], jobs, set(ids)),
    }
    if library:
        data["library_review_id"] = run["id"]
    if group_key is None:
        return {**data, **_page(groups, version, show, limit, cursor)}
    selected = next((g for g in groups if g["key"] == group_key), None)
    if selected is None:
        raise Conflict("The comparison changed. Refresh the queue before inspecting the group.")
    evidence = _evidence(db, selected, subjects, task, bool(regrouping or selected["partial"]))
    if task == "quality" and selected["grouped"] and not (regrouping or selected["partial"] or selected["offline_ids"]):
        from services.subject_inspection import add_checks

        add_checks(db, evidence["frames"], groups, selected, subjects)
        evidence["version"] = fingerprint([evidence["version"], evidence["frames"]])
    if proposals:
        from services.import_tracks import propose
        if regrouping or selected["partial"] or not selected["grouped"]:
            raise Conflict("Wait for a complete, saved burst before requesting proposals.")
        result = propose(db, evidence, selected)
        if task == "species":
            from services.import_species import propose_species
            result["species"] = propose_species(evidence["frames"], result["tracking"])
            result["version"] = fingerprint([result["version"], result["species"]["version"]])
        else:
            from services.import_keepers import propose_keepers
            result["quality"] = propose_keepers(evidence["frames"], evidence["comparison"])
            result["version"] = fingerprint([result["version"], result["quality"]["version"]])
        data["proposals"] = result
    return {**data, "group": selected, "evidence": evidence}


def recovery(db: Database, collections: list[int], jobs: list[JobDict], ids: set[int]) -> JsonDict:
    archives = [dict(row) for row in db.import_reviews.archives(collections)]
    attempts = [dict(row) for row in db.import_reviews.imports(collections)]
    archive_ids = {row["id"] for row in archives}
    imports = {row["id"] for row in attempts}
    active = []
    for job in jobs:
        if (job.get("workspace_id") != db.catalog_key
                or job["status"] not in ("queued", "running", "pausing", "paused")):
            continue
        config = job.get("config") or {}
        if job["type"] == "analysis-retry":
            if ids.isdisjoint(config.get("photo_ids") or []):
                continue
        elif job["type"] == "send-to-nas":
            if config.get("pending_archive_id") not in archive_ids:
                continue
        elif job["type"] == "import":
            if config.get("parent_import_job_id") not in imports and config.get("root_import_job_id") not in imports:
                continue
        else:
            continue
        active.append({"id": job["id"], "type": job["type"], "status": job["status"]})
    return {"import_attempts": attempts, "archives": archives, "active_jobs": active}


def _comparison(db: Database, ids: list[int], effective: JsonDict, blocked: bool) -> tuple[JsonDict, dict[int, JsonDict]]:
    from burst_evidence import build_evidence_pack

    rows = {r["id"]: r for r in db.photos.best_batch_rows_by_ids(ids)}
    if not rows:
        return {"incomplete": True, "ranking_status": "unscored", "ranked_candidate_id": None,
                "reason": "No online frames"}, {}
    pack = build_evidence_pack(db, next(pid for pid in ids if pid in rows), [rows[pid] for pid in ids if pid in rows],
                               effective_cfg=effective)
    cards = {card["id"]: card for card in pack["cards"]}
    incomplete = (blocked or len(cards) != len(ids) or not pack["scored"]
                  or any(card.get("selection_eligible") is False for card in cards.values()))
    return {
        "incomplete": incomplete, "ranking_status": pack.get("ranking_status", "unscored"),
        "reason": pack.get("unscored_reason") or ("Comparison incomplete." if incomplete else pack.get("keep_review_message")),
        "ranked_candidate_id": None if incomplete else pack.get("ranked_candidate_id"),
        "ambiguity": pack["ambiguity"],
        "scoring": pack["scoring"],
    }, cards


def _evidence(
    db: Database, group: JsonDict, subjects: dict[int, list[JsonDict]], task: str, unstable: bool,
) -> JsonDict:
    from burst_evidence import card_urls
    from services.analysis_retry import explain_selected
    from services.photo_locations import get_photo_location_paths
    from services.species_review_evidence import MAX_REVIEW_PHOTOS, build_species_evidence
    from sql_chunks import chunked

    ids = group["photo_ids"]
    online = [pid for pid in ids if pid not in group["offline_ids"]]
    effective = db.effective_config()
    rows = db.photos.review_rows(ids)
    paths = get_photo_location_paths(db, ids)
    readiness = {}
    if online:
        readiness = {r["photo_id"]: r for r in explain_selected(db, online, effective)["photos"]}
    incomplete = [pid for pid in ids if not readiness.get(pid, {}).get("eligible")]
    retryable = [pid for pid in group["pending_ids"] if readiness.get(pid, {}).get("required_stages")]
    blocked = bool(unstable or not group["grouped"] or group["missing_subject_ids"] or incomplete)
    comparison, cards = _comparison(db, ids, effective, blocked) if task == "quality" else (None, {})
    species = {}
    masks = {}
    candidates: set[int] = set()
    if task == "species":
        masks = db.photos.analysis_evidence_rows(ids, detection_store.detector_floor(db, None))
        for batch in chunked(ids, MAX_REVIEW_PHOTOS):
            pack = build_species_evidence(db, list(batch))
            species.update({row["id"]: row for row in pack["photos"]})
            candidates.update(s["prediction_id"] for c in pack["candidate_selections"] for s in c["subjects"])
    frames = []
    for pid in ids:
        row = rows[pid]
        card = cards.get(pid, {})
        review = species.get(pid)
        if review:
            for subject in review["subjects"]:
                for prediction in subject["predictions"]:
                    prediction["candidate"] = prediction["prediction_id"] in candidates
        mask = masks.get(pid)
        urls = card_urls(pid, has_mask=bool(mask and mask["has_mask"]),
                         mask_variant=mask["mask_variant"] if mask else None)
        frame = {
            **urls, **card, "id": pid, "filename": row["filename"],
            "flag": row["flag"], "rating": row["rating"], "pending": pid in group["pending_ids"],
            "sidecar_pending": pid in group["sidecar_pending_ids"],
            "analysis": readiness.get(pid), "species": review,
            "species_assignments": review["species_assignments"] if review else db.species_provenance.assignments(pid),
            "location": json.loads(db.edit_history.photo_location_state(pid)), "location_path": paths.get(pid, []),
            "original_gps_present": row["latitude"] is not None and row["longitude"] is not None,
            "reviewed_gps_present": row["reviewed_latitude"] is not None and row["reviewed_longitude"] is not None,
            "regions": [{**d, "crop_url": f"/photos/{pid}/crop?detection_id={d['id']}"}
                        for d in subjects.get(pid, [])],
        }
        frame["original_focus_url"] = frame["focus_crop_url"] + "&source=original"
        # A ranking position does not authorize rejecting the rest of a burst.
        frame.pop("role", None)
        frames.append(frame)
    return {"frames": frames, "comparison": comparison, "review_required": True,
            "incomplete_ids": incomplete, "retryable_ids": retryable,
            "version": fingerprint([group["key"], frames, comparison])}
