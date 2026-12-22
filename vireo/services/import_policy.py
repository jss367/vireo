"""Review modes and independent release evidence. No client can supply validation."""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass
from typing import TYPE_CHECKING

from services.import_reviews import Conflict, fingerprint

if TYPE_CHECKING:
    from sqlite3 import Row

    from db import Database
    from services.service_types import JsonDict


@dataclass(frozen=True)
class Validation:
    """One independent trial per encounter, with limits fixed before evaluation."""
    study: str
    profile: str
    encounters: int
    covered: int
    errors: int
    confidence: float
    max_error: float
    min_coverage: float
    automatic: bool = False

    def bounds(self) -> tuple[float, float]:
        from scipy.stats import beta
        n, k, e = self.encounters, self.covered, self.errors
        if not (self.study and self.profile and 0 <= e <= k <= n and k and .5 < self.confidence < 1):
            raise ValueError("Invalid independent evaluation")
        upper = 1. if e == k else float(beta.ppf(self.confidence, e+1, k-e))
        lower = float(beta.ppf(1-self.confidence, k, n-k+1))
        return upper, lower

    def passed(self) -> bool:
        upper, lower = self.bounds()
        return 0 < self.max_error < 1 and 0 < self.min_coverage <= 1 and upper <= self.max_error and lower >= self.min_coverage


# Only independently reviewed, version-specific results ship here. No inference from agent agreement.
SPECIES_VALIDATION: Validation | None = None
ACTIONS = {"species": "species", "pick": "quality", "reject": "quality"}


def entries(db: Database, run: Row) -> list[JsonDict]:
    return [{**dict(row), "payload": json.loads(row["payload"])} for row in db.import_reviews.journal(run["id"])]


def save(db: Database, run: Row, action: str, event: str, token: str, payload: JsonDict) -> None:
    db.import_reviews.save_event(run["id"], action, event, token, json.dumps(payload, allow_nan=False))


def controls(run: Row, events: list[JsonDict]) -> JsonDict:
    tasks = json.loads(run["scope"])["tasks"]
    result: JsonDict = {}
    for action, task in ACTIONS.items():
        if task not in tasks:
            continue
        validation = SPECIES_VALIDATION if action == "species" else None
        approved = validation is not None and validation.passed()
        version = fingerprint([action, asdict(validation) if validation else None])
        history = [e for e in events if e["action"] == action]
        choice = next((e for e in reversed(history) if e["event"] == "mode"), None)
        paused = any(e["event"] == "audit" and e["payload"]["result"] != "ok" for e in history)
        modes = ["observe", "assist"]
        if approved and validation and validation.automatic and not paused:
            modes.append("automatic")
        mode = choice["payload"]["mode"] if choice and choice["payload"]["release"] == version else "observe"
        result[action] = {"mode": mode if mode in modes and not paused else "observe", "paused": paused,
                          "choices": modes if not paused else ["observe"], "validated": approved,
                          "release": version, "choice_id": choice["id"] if choice else None,
                          "study": validation.study if validation else None}
    return result


def choose(db: Database, run: Row, body: JsonDict) -> JsonDict:
    action, mode = body["action"], body["mode"]
    events = entries(db, run)
    policy = controls(run, events)
    if not isinstance(action, str) or action not in policy:
        raise ValueError("Choose an action in this review")
    current = policy[action]
    if (mode not in current["choices"] or body["release"] != current["release"]
            or body["choice_id"] != current["choice_id"]):
        raise Conflict("This mode is unavailable or the policy changed. Refresh the review.")
    payload = {"mode": mode, "release": current["release"]}
    save(db, run, action, "mode", fingerprint([action, current["choice_id"], payload]), payload)
    return controls(run, entries(db, run))


def profile(subject: JsonDict, region: JsonDict, settings: str) -> str:
    from services import import_species, import_tracks
    sources = sorted((s["model"], s["labels"]) for s in subject["sources"])
    return fingerprint([import_species.RECIPE, import_tracks.RECIPE, sources,
                        region["visual"]["detector"], settings])


def _keyword(db: Database, identity: JsonDict) -> int | None:
    """Only reuse an exact local species keyword with matching source identity."""
    target = db.keywords.species_confirmation_target(identity["name"])
    keyword = target["keyword"]
    tid = identity["taxon_id"]
    if (not keyword or not tid or identity["key"] != f"taxon:{tid}" or identity["rank"] != "species"
            or keyword["name"] != identity["name"] or keyword["type"] != "taxonomy"
            or keyword["source_taxon_id"] not in (None, tid)):
        return None
    for taxon in target["taxa"]:
        if (taxon["id"] == keyword["taxon_id"] and taxon["rank"] == "species"
                and taxon["inat_id"] == tid and taxon["name"] == identity["scientific_name"]):
            return keyword["id"]
    return None


def changes(db: Database, run: Row, packet: JsonDict, policy: JsonDict) -> list[JsonDict]:
    """Only untouched single-animal agreements can enter a released additive batch."""
    release = SPECIES_VALIDATION
    if (not release or not policy["validated"] or policy["mode"] == "observe" or policy["paused"]
            or packet["group"]["status"] != "unstarted" or packet["recovery"]["active_jobs"]
            or packet["proposals"]["species"]["conflicts"]):
        return []
    protected = db.import_reviews.protected(run["id"])
    frames = {f["id"]: f for f in packet["evidence"]["frames"]}
    settings = fingerprint(db.effective_config().get("pipeline", {}))
    result = []
    for photo in packet["proposals"]["species"]["photos"]:
        pid = photo["photo_id"]
        f = frames[pid]
        if (not photo["single_animal_agreement"] or pid in protected or f["sidecar_pending"]
                or f["rating"] or f["flag"] != "none" or len(f["species"]["subjects"]) != 1
                or pid in packet["evidence"]["incomplete_ids"] or pid in packet["group"]["offline_ids"]):
            continue
        subject, = photo["subjects"]
        region, = f["regions"]
        visual = region.get("visual") or {}
        if (not visual.get("generation") or not visual.get("mask_shape") or subject.get("conflict")
                or profile(subject, region, settings) != release.profile):
            continue
        identity = subject["identity"]
        kid = _keyword(db, identity)
        if kid is not None:
            result.append({"photo_id": pid, "detection_id": region["id"], "keyword_id": kid,
                           "species": identity["name"], "taxon": identity["key"]})
    return result if len(result) <= 100 else []
