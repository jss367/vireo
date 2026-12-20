"""Human decisions on individual animals in a photo, shared across workspaces."""

from __future__ import annotations

import hashlib
import json
import math
import uuid
from collections import Counter
from datetime import UTC, datetime
from typing import TYPE_CHECKING

from detection_id import detection_prompt_runtime, prompt_frame_id
from keyword_normalization import keyword_match_key
from services import detection_store, keyword_tagging
from services.identity_alternatives import (
    IdentityHistoryConflict,
    IdentityHistoryStale,
    normalize_candidates,
    reconcile_keyword_intents,
    uncertainty_text,
)
from services.species_provenance import validate_provenance

if TYPE_CHECKING:
    from db import Database
    from services.service_types import JsonDict


ACTION = "subject_identification"
_STALE = "The subject or its identification changed. Reload the photo before saving."
_UNREVIEWED = {"status": "unreviewed", "keyword_id": None, "revision": None, "details": {}}


class PhotoUnavailable(LookupError):
    """The reviewed photo is absent or outside the current workspace."""


def _region(row: JsonDict) -> JsonDict:
    frame = prompt_frame_id(detection_prompt_runtime(row))
    box = {k: row["box_" + k] for k in "xywh"}
    valid = (frame and len(frame) == 64
             and all(isinstance(v, (float, int)) and math.isfinite(v) and 0 <= v <= 1 for v in box.values())
             and box["w"] > 0 and box["h"] > 0
             and box["x"] + box["w"] <= 1.000001 and box["y"] + box["h"] <= 1.000001)
    return {"detection_id": row["id"], "frame_id": frame if valid else None, "box": box}


def _anchor(region: JsonDict) -> tuple:
    return region["frame_id"], *(region["box"][k] for k in "xywh")


def _version(pid: int, item: JsonDict) -> str:
    return hashlib.sha256(json.dumps([pid, item], sort_keys=True).encode()).hexdigest()


def subjects(db: Database, pid: int) -> list[JsonDict]:
    """Resolve links from current regions on every read, without changing the catalog.

    A model can replace a detection, or a redraw can reuse its ID. Only an
    unambiguous exact region on the same decoded frame inherits a decision.
    Detached observations keep their own region and remain editable by ID.
    """
    if not db.photos.get(pid, verify_workspace=True):
        raise PhotoUnavailable("Photo is unavailable in the active workspace")
    regions = [_region(dict(d)) for d in detection_store.get_detections(db, pid)
               if d["category"] == "animal" and d["detector_model"] != "full-image"]
    counts = Counter(map(_anchor, regions))
    saved = {_anchor(row): row for row in db.subject_observations.for_photo(pid)}
    results = []
    for region in regions:
        anchor = _anchor(region)
        reason = None
        if not region["frame_id"]:
            reason = "Verify the original frame or run detection again before identifying this subject."
        elif counts[anchor] != 1:
            reason = "Multiple detections cover this exact region. Review the boxes before identifying it."
        existing = None if reason else saved.pop(anchor, None)
        item = {**_UNREVIEWED, "observation_id": None, "species": None, **region, **(existing or {})}
        item["blocked_reason"] = reason
        results.append(item)
    for row in saved.values():
        if row["status"] != "unreviewed":
            results.append({**row, "detection_id": None, "blocked_reason": None})
    for item in results:
        item["review_version"] = _version(pid, item)
        item.pop("change_token", None)
    return results


def _target(db: Database, pid: int, body: JsonDict) -> JsonDict:
    ws = body.get("observed_workspace_id")
    if (type(ws) is not int or ws != db.require_workspace_id()
            or ws != db.workspaces.most_recently_opened_id()):
        raise IdentityHistoryConflict("The workspace changed. Reload the photo before saving.")
    oid, did = body.get("observation_id"), body.get("detection_id")
    if (oid is None) == (did is None) or (oid is not None and not isinstance(oid, str)) or (
            did is not None and type(did) is not int):
        raise ValueError("Supply one observation_id or detection_id")
    if not isinstance(body.get("review_version"), str):
        raise ValueError("Supply the review_version shown for this subject")
    for item in subjects(db, pid):
        if (oid is not None and item["observation_id"] == oid) or (
                did is not None and item["detection_id"] == did):
            if item["blocked_reason"] or item["review_version"] != body["review_version"]:
                raise IdentityHistoryConflict(item["blocked_reason"] or _STALE)
            return item
    raise IdentityHistoryConflict(_STALE)


def _check_unresolved(db: Database, pid: int, name: str) -> None:
    alternatives = db.identity_alternatives.for_photos([pid]).get(pid)
    if alternatives:
        names = alternatives["candidates"]
        if (keyword_match_key(name) in {keyword_match_key(n) for n in names}
                or db.identity_alternatives.candidate_identities([name])
                & db.identity_alternatives.candidate_identities(names)):
            raise IdentityHistoryConflict("Resolve the photo’s existing species alternatives before confirming this name.")


def _species_keyword(db: Database, pid: int, value: object) -> int:
    name = normalize_candidates([value], minimum=1)[0]
    _check_unresolved(db, pid, name)
    links = db.identity_alternatives.candidate_links([pid], [name]).get(pid, [])
    if links:
        if len(links) > 1:
            raise ValueError("Multiple species match this name. Resolve the conflicting taxonomy first.")
        return links[0]["keyword_id"]
    existing = db.keywords.scoped_species_keyword_id(name)
    return existing if existing is not None else db.keywords.add(name, is_species=True)


def _decision(db: Database, pid: int, body: JsonDict) -> JsonDict:
    status = body.get("status")
    if status not in ("confirmed", "tentative", "unknown", "unreviewed"):
        raise ValueError("Choose confirmed, tentative, unknown or unreviewed")
    if status != "confirmed" and "species" in body:
        raise ValueError("Only a confirmed identification can assign a species")
    if status != "tentative" and ("candidates" in body or "missing_evidence" in body):
        raise ValueError("Only tentative identifications can hold alternatives")
    if status == "unreviewed":
        return dict(_UNREVIEWED)
    provenance = validate_provenance(db, [pid], body.get("provenance", {"method": "manual_unspecified"}))
    if (provenance["method"] in ("model_proposed", "imported_unknown")
            or provenance.get("detection_id") is not None):
        raise ValueError("Record human evidence for the selected subject without a separate detection ID")
    details: JsonDict = {"provenance": provenance}
    kid = None
    if status == "confirmed":
        kid = _species_keyword(db, pid, body.get("species"))
    elif status == "tentative":
        names = normalize_candidates(body.get("candidates"), minimum=1)
        seen: set[str] = set()
        for name in names:
            keys = db.identity_alternatives.candidate_identities([name])
            if seen & keys:
                raise ValueError("Use one name per candidate species")
            seen.update(keys)
        details["candidates"] = names
        details["missing_evidence"] = uncertainty_text(body.get("missing_evidence", ""), "missing_evidence")
    return {"status": status, "keyword_id": kid, "details": details}


def _apply(db: Database, pid: int, oid: str, before: JsonDict, after: JsonDict) -> None:
    """Recompute affected contributions against live siblings, including during history replay."""
    old, new = before["keyword_id"], after["keyword_id"]
    repo = db.subject_observations
    changed = []
    if new is not None and db.species_provenance.state(pid, new) is None:
        keyword_tagging.tag_photo(db, pid, new)
        repo.mark_projection(pid, new)
        changed.append(new)
    repo.set_decision(pid, oid, after)
    if old is not None and old != new and repo.removable(pid, old):
        keyword_tagging.untag_photo(db, pid, old)
        changed.append(old)
    if changed:
        names = []
        for kid in changed:
            name = db.keywords.name_of(kid)
            if name is None:
                raise IdentityHistoryConflict("The species keyword changed. Refresh the photo.")
            names.append(name)
        reconcile_keyword_intents(db, pid, names)


def _snapshot(db: Database, oid: str, row: JsonDict) -> str:
    kid = row["keyword_id"]
    return json.dumps({"observation_id": oid, "status": row["status"], "keyword_id": kid,
                       "revision": row["revision"], "details": row["details"],
                       "keyword": db.keywords.species_assignment_identity(kid) if kid is not None else None},
                      sort_keys=True)


def decide(db: Database, pid: int, body: JsonDict) -> JsonDict:
    """Serialize a single subject edit, the photo tag delta, XMP intents and one history step."""
    with db.transaction(immediate=True):
        before = _target(db, pid, body)
        after = _decision(db, pid, body)
        oid = before["observation_id"]
        old_details = {k: v for k, v in before["details"].items() if k != "recorded_at"}
        if (before["status"], before["keyword_id"], old_details) == (
                after["status"], after["keyword_id"], after["details"]):
            return {"changed": False, "observation_id": oid}
        if oid is None:
            oid = db.subject_observations.create(pid, before["detection_id"], before["frame_id"], before["box"])
        after["revision"] = uuid.uuid4().hex
        if after["status"] != "unreviewed":
            after["details"]["recorded_at"] = datetime.now(UTC).isoformat()
        _apply(db, pid, oid, before, after)
        source = after["details"].get("provenance", {})
        edit_id = db.record_edit(
            ACTION, f"Subject identification ({after['status']})", None,
            [{"photo_id": pid, "old_value": _snapshot(db, oid, before), "new_value": _snapshot(db, oid, after)}],
            source=source.get("reviewer"), reason=source.get("reason"),
        )
        return {"changed": True, "observation_id": oid, "entry_id": edit_id}


def replay(db: Database, pid: int, before: JsonDict, after: JsonDict) -> None:
    if not db.photos.get(pid, verify_workspace=True):
        raise IdentityHistoryConflict("Restore access to this photo before editing its history.")
    oid = before["observation_id"]
    current = next((r for r in db.subject_observations.for_photo(pid) if r["observation_id"] == oid), None)
    if current is None or current["revision"] != before["revision"]:
        raise IdentityHistoryStale(_STALE)
    for state in (before, after):
        kid = state["keyword_id"]
        if kid is not None and db.keywords.species_assignment_identity(kid) != state["keyword"]:
            raise IdentityHistoryStale(_STALE)
    if after["keyword_id"] is not None:
        _check_unresolved(db, pid, after["keyword"]["name"])
    _apply(db, pid, oid, before, after)
