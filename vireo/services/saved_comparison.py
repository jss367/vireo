"""Preview saved measurements across a complete review group without changing selections."""
from __future__ import annotations

from typing import TYPE_CHECKING

from burst_evidence import build_evidence_pack
from focus_crop import valid_subject_box
from subject_ranking import SubjectComparison, comparison_analysis, mask_review_state, resolve_subject
from subjects import retained

if TYPE_CHECKING:
    from db import Database
    from services.service_types import JsonDict


def _available(db: Database, photo: JsonDict, effective: JsonDict) -> list[int]:
    """Only explicit, current generations, including a reviewer-selected weak detection."""
    pid = photo["id"]
    choices = []
    for region in retained(db, pid, min_conf=0):
        did = region["id"]
        if not valid_subject_box(region) or not db.subjects.has_ranking_analysis(did):
            continue
        detection, selection = resolve_subject(db, pid, SubjectComparison(subject_overrides={pid: did}))
        if not detection:
            continue
        key, analysis, evidence = comparison_analysis(db, photo, detection, effective)
        if not analysis or evidence["status"] != "selected_current":
            continue
        selection["analysis_key"] = key
        if mask_review_state(db, pid, selection, analysis)["verdict"] != "invalid":
            choices.append(did)
    return choices


def preview(db: Database, group: JsonDict, frames: list[JsonDict], choices: dict[int, int]) -> JsonDict:
    """Re-score the original window, never combining scores from separate runs."""
    ids = group["photo_ids"]
    rows = {row["id"]: dict(row) for row in db.photos.best_batch_rows_by_ids(ids)}
    if (len(ids) < 2 or group["partial"] or not group["grouped"] or group["offline_ids"]
            or set(rows) != set(ids) or [f["id"] for f in frames] != ids):
        raise ValueError("Refresh and select a complete online burst")
    effective = db.effective_config()
    options = {pid: _available(db, rows[pid], effective) for pid in ids}
    if any(did not in options.get(pid, []) for pid, did in choices.items()):
        raise ValueError("The chosen measurement is unavailable. Refresh the comparison.")
    overrides = {pid: items[0] for pid, items in options.items() if len(items) == 1}
    overrides.update(choices)
    undecided = [pid for pid, items in options.items() if len(items) > 1 and pid not in choices]
    result = {
        "options": [{"photo_id": pid, "detection_ids": items,
                     "urls": [f"/photos/{pid}/crop?detection_id={did}" for did in items]} for pid, items in options.items() if items],
        "undecided": undecided, "total": len(ids), "eligible": 0, "frames": [],
        "baseline": sum(bool(f.get("has_quality")) and f.get("selection_eligible") is not False for f in frames),
        "complete": False, "leader": None,
    }
    if undecided or not overrides:
        return result
    pack = build_evidence_pack(db, ids[0], [rows[pid] for pid in ids], effective_cfg=effective,
                               comparison=SubjectComparison(subject_overrides=overrides))
    cards = {c["id"]: c for c in pack["cards"]}
    details = []
    for pid in ids:
        card = cards[pid]
        usable = (card["rank"] is not None and card["has_quality"]
                  and card["mask_review"]["verdict"] != "invalid"
                  and (pid not in overrides or card["comparison_evidence"]["status"] == "selected_current"))
        details.append({"id": pid, "filename": card["filename"], "eligible": usable,
                        "saved": pid in overrides, "focus_crop_url": card["focus_crop_url"],
                        "focus_crop_mask_url": card["focus_crop_mask_url"],
                        "reason": None if usable else " ".join(card["reasons"]) or "No comparable measurement"})
    count = sum(c["eligible"] for c in details)
    complete = bool(pack["scored"] and count == len(ids))
    result.update(frames=details, eligible=count, complete=complete,
                  leader=pack.get("ranked_candidate_id") if complete else None)
    return result
